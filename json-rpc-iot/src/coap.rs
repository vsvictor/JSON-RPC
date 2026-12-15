//! CoAP header subset. Version 1, a token, options, and an optional payload marker.
//!
//! Known options are OSCORE, Observe, Uri-Path, Content-Format, Max-Age,
//! Block1, Block2, Size2, Proxy-Uri, Proxy-Scheme, Size1, Echo, and Request-Tag.
//! OSCORE is option 9. A second option 9, flag bit `0x80`, `0x40`, or `0x20`,
//! a Partial IV longer than 5 bytes, a kid context whose length byte is
//! missing or zero, a truncated value, or option 9 without a payload rejects
//! the packet. Bit `0x20` is the Group Flag. This parser rejects it.
//! Group mode reads that bit with `OscoreOption::parse_group`, which requires
//! it. An empty value is the response that reuses the request nonce.
//! Size1 is option 60 and Size2 is option 28. Both are even. A missing value
//! stays a packet. Each value is an unsigned integer of 0 to 4 bytes.
//! Max-Age is option 14 and stays even. A value is an unsigned integer of
//! 0 to 4 bytes. Length 0 is 0. A longer value is `CoAP option truncated`.
//! A repeated option 14 keeps the first value. A response does not set it.
//! Proxy-Uri is option 35 and Proxy-Scheme is option 39. Both are odd.
//! A value of length 0 is `CoAP option truncated`. Any other odd unknown
//! option is rejected.
//! An even unknown option is skipped. An odd unknown option is rejected.
//! Echo is option 252 and is 1 to 40 bytes. Request-Tag is option 292 and
//! is 0 to 8 bytes. A length outside that bound rejects the packet. A repeated
//! option other than OSCORE keeps the first value. A missing Request-Tag and
//! an empty one differ.
//! This parser does not read DTLS records. An enabled session decrypts with
//! the `dtls` crate first, and these bytes are then the CoAP header. A nibble
//! 15 that is not the byte `0xff` is
//! `CoAP payload marker missing`.

use std::collections::HashMap;

use json_rpc_transport::TransportError;

pub(crate) const MAX_PACKET: usize = 1152;
pub(crate) const CODE_EMPTY: u8 = 0;
pub(crate) const CODE_POST: u8 = 2;
/// Outer code of a unary OSCORE response: 2.04 Changed.
pub(crate) const CODE_CHANGED: u8 = 0x44;
pub(crate) const CODE_CONTENT: u8 = 69;
pub(crate) const TYPE_CON: u8 = 0;
pub(crate) const TYPE_NON: u8 = 1;
pub(crate) const TYPE_ACK: u8 = 2;
pub(crate) const TYPE_RST: u8 = 3;

const VERSION: u8 = 1;
const MARKER: u8 = 0xff;
const OSCORE: u16 = 9;
const OBSERVE: u16 = 6;
const URI_PATH: u16 = 11;
const CONTENT_FORMAT: u16 = 12;
const MAX_AGE: u16 = 14;
const BLOCK2: u16 = 23;
const BLOCK1: u16 = 27;
const SIZE2: u16 = 28;
const PROXY_URI: u16 = 35;
const PROXY_SCHEME: u16 = 39;
const SIZE1: u16 = 60;
const ECHO: u16 = 252;
const REQUEST_TAG: u16 = 292;
pub(crate) const ECHO_MIN_LEN: usize = 1;
pub(crate) const ECHO_MAX_LEN: usize = 40;
pub(crate) const REQUEST_TAG_MAX_LEN: usize = 8;
const JSON_FORMAT: u32 = 50;
const MAX_BLOCK_PARTS: usize = 16_384;

/// OSCORE option 9. `piv` is absent when `n` is 0. `kid` is absent when the
/// kid flag is clear; `Some` of an empty vector is a present empty kid.
/// `kid_context` is absent when flag `h` is clear. An empty context is not
/// encoded and is not read from the wire. Bit `0x20` is the Group Flag.
/// [`Self::parse`] rejects it. [`Self::parse_group`] requires it and does
/// not store it. [`Self::encode`] leaves it clear.
/// [`Self::encode_group`] sets it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OscoreOption {
    pub piv: Option<Vec<u8>>,
    pub kid: Option<Vec<u8>>,
    pub kid_context: Option<Vec<u8>>,
}

/// Kid and Partial IV of an OSCORE request, kept for the response AAD.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OscoreRequest {
    pub kid: Vec<u8>,
    pub piv: Vec<u8>,
}

impl OscoreOption {
    /// Reads one option value. An empty value is every flag clear.
    /// Flag bits `0x80`, `0x40`, and `0x20` are `CoAP option truncated`.
    pub(crate) fn parse(value: &[u8]) -> Result<Self, TransportError> {
        Self::parse_flags(value, 0b1110_0000, false)
    }

    /// Reads one group-mode option. Bit `0x20` is required.
    /// Bits `0x80` and `0x40` stay `CoAP option truncated`. The flag is not stored.
    pub(crate) fn parse_group(value: &[u8]) -> Result<Self, TransportError> {
        Self::parse_flags(value, 0b1100_0000, true)
    }

    fn parse_flags(value: &[u8], reserved: u8, group: bool) -> Result<Self, TransportError> {
        if value.is_empty() {
            if group {
                return Err(TransportError::new("CoAP option truncated"));
            }
            return Ok(Self {
                piv: None,
                kid: None,
                kid_context: None,
            });
        }
        if value.len() > 255 {
            return Err(TransportError::new("CoAP option truncated"));
        }
        let flags = value[0];
        if flags & reserved != 0 || (group && flags & 0x20 == 0) {
            return Err(TransportError::new("CoAP option truncated"));
        }
        let n = usize::from(flags & 0b0000_0111);
        if n > 5 || value.len() < 1 + n {
            return Err(TransportError::new("CoAP option truncated"));
        }
        let piv = if n == 0 {
            None
        } else {
            Some(value[1..1 + n].to_vec())
        };
        let mut cursor = 1 + n;
        let kid_context = if flags & 0b0001_0000 != 0 {
            if cursor >= value.len() {
                return Err(TransportError::new("CoAP option truncated"));
            }
            let s = usize::from(value[cursor]);
            cursor += 1;
            let Some(end) = cursor.checked_add(s) else {
                return Err(TransportError::new("CoAP option truncated"));
            };
            if s == 0 || end > value.len() {
                return Err(TransportError::new("CoAP option truncated"));
            }
            let context = value[cursor..end].to_vec();
            cursor = end;
            Some(context)
        } else {
            None
        };
        let kid_flag = flags & 0b0000_1000 != 0;
        if !kid_flag && cursor != value.len() {
            return Err(TransportError::new("CoAP option truncated"));
        }
        let kid = if kid_flag {
            Some(value[cursor..].to_vec())
        } else {
            None
        };
        Ok(Self {
            piv,
            kid,
            kid_context,
        })
    }

    /// Writes the value. All flags clear is an empty value, not a zero flag byte.
    /// An empty kid context does not set flag `h`.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let n = self.piv.as_ref().map(|piv| piv.len()).unwrap_or(0);
        let kid_context = self
            .kid_context
            .as_ref()
            .filter(|context| !context.is_empty());
        if n == 0 && self.kid.is_none() && kid_context.is_none() {
            return Vec::new();
        }
        let mut flags = u8::try_from(n).unwrap_or(0);
        if self.kid.is_some() {
            flags |= 0b0000_1000;
        }
        if kid_context.is_some() {
            flags |= 0b0001_0000;
        }
        let context_len = kid_context.map(|context| 1 + context.len()).unwrap_or(0);
        let kid_len = self.kid.as_ref().map(|kid| kid.len()).unwrap_or(0);
        let mut out = Vec::with_capacity(1 + n + context_len + kid_len);
        out.push(flags);
        if let Some(piv) = &self.piv {
            out.extend_from_slice(piv);
        }
        if let Some(context) = kid_context {
            out.push(u8::try_from(context.len()).unwrap_or(0));
            out.extend_from_slice(context);
        }
        if let Some(kid) = &self.kid {
            out.extend_from_slice(kid);
        }
        out
    }

    /// Same bytes as [`Self::encode`] with the Group Flag set.
    /// An option that [`Self::encode`] leaves empty is the single flag byte.
    pub(crate) fn encode_group(&self) -> Vec<u8> {
        let mut bytes = self.encode();
        if bytes.is_empty() {
            return vec![0x20];
        }
        bytes[0] |= 0x20;
        bytes
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Block {
    pub num: u32,
    pub more: bool,
    pub szx: u8,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct WireOptions {
    pub observe: Option<u32>,
    pub uri_path: Option<Vec<u8>>,
    pub content_format_json: bool,
    /// RFC 7252 Max-Age. `None` is absence. `Some(0)` is a present zero.
    pub max_age: Option<u32>,
    pub block1: Option<Block>,
    pub block2: Option<Block>,
    /// RFC 7959 Size1. `None` is absence. A present value is the full body.
    pub size1: Option<u32>,
    /// RFC 7959 Size2. `None` is absence. A present value is the full body.
    pub size2: Option<u32>,
    /// RFC 7252 Proxy-Uri. `None` is absence. An empty value is rejected.
    pub proxy_uri: Option<Vec<u8>>,
    /// RFC 7252 Proxy-Scheme. `None` is absence. An empty value is rejected.
    pub proxy_scheme: Option<Vec<u8>>,
    /// Opaque Echo. `None` is absence. A set value is 1 to 40 bytes.
    pub echo: Option<Vec<u8>>,
    /// Opaque Request-Tag. `None` is absence. `Some` of an empty vector is
    /// a present empty tag, and that is a different state.
    pub request_tag: Option<Vec<u8>>,
    /// OSCORE option 9. `None` is absence. A set value may be empty.
    pub oscore: Option<OscoreOption>,
}

#[derive(Clone, Debug)]
pub(crate) struct Packet {
    pub ty: u8,
    pub code: u8,
    pub message_id: u16,
    /// Last packet of this frame. One-packet frames keep [`Self::message_id`].
    pub end_id: u16,
    pub token: Vec<u8>,
    pub payload: Vec<u8>,
    pub observe: Option<u32>,
    pub uri_path: Option<Vec<u8>>,
    pub content_format: Option<u32>,
    pub max_age: Option<u32>,
    pub block1: Option<Block>,
    pub block2: Option<Block>,
    pub size1: Option<u32>,
    pub size2: Option<u32>,
    pub proxy_uri: Option<Vec<u8>>,
    pub proxy_scheme: Option<Vec<u8>>,
    pub echo: Option<Vec<u8>>,
    pub request_tag: Option<Vec<u8>>,
    pub oscore: Option<OscoreOption>,
    /// Set after a successful request decryption. Absent on the wire decode.
    pub oscore_request: Option<OscoreRequest>,
}

/// Block1 inbox key. A missing tag is the token alone.
/// `Some` of an empty vector is a different key from a missing tag.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) enum AssemblyKey {
    Token(Vec<u8>),
    Tagged { token: Vec<u8>, tag: Vec<u8> },
}

pub(crate) fn assembly_key(token: &[u8], tag: &Option<Vec<u8>>) -> AssemblyKey {
    match tag {
        None => AssemblyKey::Token(token.to_vec()),
        Some(tag) => AssemblyKey::Tagged {
            token: token.to_vec(),
            tag: tag.clone(),
        },
    }
}

#[derive(Debug, Default)]
pub(crate) struct BlockAssembly {
    parts: HashMap<u32, Vec<u8>>,
    end: Option<u32>,
    ready: Option<Vec<u8>>,
    poison: bool,
    /// Request-Tag of the first Block1. Outer `None` means not recorded yet.
    /// Inner `None` is a recorded absence, which is not an empty tag.
    opened_tag: Option<Option<Vec<u8>>>,
    /// First present Size1 in this Block1 series.
    noted_size1: Option<u32>,
    /// A later Size1 differed from `noted_size1`.
    size1_conflict: bool,
}

impl BlockAssembly {
    /// Stores one block. A repeated NUM keeps the first body.
    ///
    /// Returns the joined document once NUM `0..=end` is present and the
    /// frame with M cleared has been seen.
    pub(crate) fn push(&mut self, block: &Block, chunk: Vec<u8>) -> Option<Vec<u8>> {
        if let Some(ready) = &self.ready {
            return Some(ready.clone());
        }
        if self.poison {
            return None;
        }
        if !self.parts.contains_key(&block.num) && self.parts.len() >= MAX_BLOCK_PARTS {
            self.poison = true;
            return None;
        }
        self.parts.entry(block.num).or_insert(chunk);
        if !block.more {
            self.end = Some(block.num);
        }
        let end = self.end?;
        let need = (end as usize).saturating_add(1);
        if self.parts.len() < need {
            return None;
        }
        let mut out = Vec::new();
        for num in 0..=end {
            let Some(part) = self.parts.get(&num) else {
                return None;
            };
            out.extend_from_slice(part);
        }
        self.ready = Some(out.clone());
        Some(out)
    }

    /// Records the Request-Tag of the first Block1, including absence.
    /// A later block does not overwrite that record.
    pub(crate) fn remember_tag(&mut self, tag: &Option<Vec<u8>>) {
        if self.opened_tag.is_none() {
            self.opened_tag = Some(tag.clone());
        }
    }

    /// Whether `tag` may enter this assembly.
    ///
    /// No record yet accepts the first block. An empty tag and a missing tag
    /// are not the same record.
    pub(crate) fn same_tag(&self, tag: &Option<Vec<u8>>) -> bool {
        match &self.opened_tag {
            Some(opened) => opened == tag,
            None => true,
        }
    }

    /// Keeps the first present Size1. A different later value is a conflict.
    /// Absence on another block does not erase the first value.
    pub(crate) fn note_size1(&mut self, size1: Option<u32>) {
        let Some(value) = size1 else {
            return;
        };
        match self.noted_size1 {
            None => self.noted_size1 = Some(value),
            Some(opened) if opened != value => self.size1_conflict = true,
            Some(_) => {}
        }
    }

    pub(crate) fn size1_conflicts(&self) -> bool {
        self.size1_conflict
    }

    /// `None` was never present, so any assembled length is accepted.
    /// A conflict accepts nothing. A noted value must equal `body_len`.
    pub(crate) fn size1_accepts(&self, body_len: usize) -> bool {
        !self.size1_conflict && size1_matches(self.noted_size1, body_len)
    }
}

pub(crate) fn encode(
    ty: u8,
    code: u8,
    message_id: u16,
    token: &[u8],
    payload: &[u8],
) -> Result<Vec<u8>, TransportError> {
    encode_with(
        ty,
        code,
        message_id,
        token,
        &WireOptions::default(),
        payload,
    )
}

pub(crate) fn encode_with(
    ty: u8,
    code: u8,
    message_id: u16,
    token: &[u8],
    options: &WireOptions,
    payload: &[u8],
) -> Result<Vec<u8>, TransportError> {
    if token.len() > 8 {
        return Err(TransportError::new("CoAP token must be at most 8 bytes"));
    }
    let mut out = Vec::with_capacity(4 + token.len() + payload.len() + 8);
    out.push((VERSION << 6) | ((ty & 0x03) << 4) | (token.len() as u8));
    out.push(code);
    out.extend_from_slice(&message_id.to_be_bytes());
    out.extend_from_slice(token);
    write_options(&mut out, options)?;
    if !payload.is_empty() {
        out.push(MARKER);
        out.extend_from_slice(payload);
    }
    Ok(out)
}

/// Splits `payload` only when one frame would pass 1152 bytes.
///
/// NUM starts at 0. M is set on every frame except the last. SZX is the
/// largest value in `0..=6` whose frame still fits.
pub(crate) fn split_body(
    token_len: usize,
    base: WireOptions,
    payload: &[u8],
    request: bool,
) -> Result<Vec<(WireOptions, Vec<u8>)>, TransportError> {
    let mut single = base.clone();
    single.block1 = None;
    single.block2 = None;
    if payload.is_empty() || encoded_len(token_len, &single, payload)? <= MAX_PACKET {
        return Ok(vec![(single, payload.to_vec())]);
    }
    for szx in (0..=6).rev() {
        let size = 1_usize << (szx + 4);
        let chunks: Vec<&[u8]> = payload.chunks(size).collect();
        let mut pieces = Vec::with_capacity(chunks.len());
        let mut fits = true;
        for (index, chunk) in chunks.iter().enumerate() {
            let Some(num) = u32::try_from(index).ok() else {
                fits = false;
                break;
            };
            let mut options = base.clone();
            let block = Block {
                num,
                more: index + 1 != chunks.len(),
                szx,
            };
            if request {
                options.block1 = Some(block);
            } else {
                options.block2 = Some(block);
            }
            if encoded_len(token_len, &options, chunk)? > MAX_PACKET {
                fits = false;
                break;
            }
            pieces.push((options, chunk.to_vec()));
        }
        if fits {
            return Ok(pieces);
        }
    }
    Err(TransportError::new(format!(
        "CoAP packet exceeds {MAX_PACKET} bytes"
    )))
}

pub(crate) fn decode(bytes: &[u8]) -> Result<Packet, TransportError> {
    if bytes.len() < 4 {
        return Err(TransportError::new("CoAP packet too short"));
    }
    let version = bytes[0] >> 6;
    if version != VERSION {
        return Err(TransportError::new(format!(
            "unsupported CoAP version {version}"
        )));
    }
    let tkl = (bytes[0] & 0x0f) as usize;
    if tkl > 8 {
        return Err(TransportError::new("CoAP token must be at most 8 bytes"));
    }
    if bytes.len() < 4 + tkl {
        return Err(TransportError::new("CoAP packet truncated before token"));
    }
    let ty = (bytes[0] >> 4) & 0x03;
    let code = bytes[1];
    let message_id = u16::from_be_bytes([bytes[2], bytes[3]]);
    let token = bytes[4..4 + tkl].to_vec();
    let mut rest = &bytes[4 + tkl..];
    let mut previous = 0_u16;
    let mut observe = None;
    let mut uri_path = None;
    let mut content_format = None;
    let mut max_age = None;
    let mut block1 = None;
    let mut block2 = None;
    let mut echo = None;
    let mut request_tag = None;
    let mut oscore = None;
    let mut size1 = None;
    let mut size2 = None;
    let mut proxy_uri = None;
    let mut proxy_scheme = None;
    let mut payload = Vec::new();
    while !rest.is_empty() {
        if rest[0] == MARKER {
            payload = rest[1..].to_vec();
            break;
        }
        let delta_nibble = rest[0] >> 4;
        let len_nibble = rest[0] & 0x0f;
        if delta_nibble == 15 || len_nibble == 15 {
            return Err(TransportError::new("CoAP payload marker missing"));
        }
        let mut cursor = 1_usize;
        let delta = ext_value(rest, &mut cursor, delta_nibble)?;
        let length = ext_value(rest, &mut cursor, len_nibble)?;
        let length = usize::from(length);
        if rest.len() < cursor + length {
            return Err(TransportError::new("CoAP option truncated"));
        }
        let value = &rest[cursor..cursor + length];
        rest = &rest[cursor + length..];
        let number = previous
            .checked_add(delta)
            .ok_or_else(|| TransportError::new("CoAP option truncated"))?;
        previous = number;
        match number {
            OBSERVE if observe.is_none() => observe = Some(read_uint(value)?),
            URI_PATH if uri_path.is_none() => uri_path = Some(value.to_vec()),
            CONTENT_FORMAT if content_format.is_none() => {
                content_format = Some(read_uint(value)?);
            }
            MAX_AGE if max_age.is_none() => max_age = Some(read_uint(value)?),
            BLOCK2 if block2.is_none() => block2 = Some(parse_block(value)?),
            BLOCK1 if block1.is_none() => block1 = Some(parse_block(value)?),
            SIZE2 if size2.is_none() => size2 = Some(read_uint(value)?),
            PROXY_URI if proxy_uri.is_none() => {
                if value.is_empty() {
                    return Err(TransportError::new("CoAP option truncated"));
                }
                proxy_uri = Some(value.to_vec());
            }
            PROXY_SCHEME if proxy_scheme.is_none() => {
                if value.is_empty() {
                    return Err(TransportError::new("CoAP option truncated"));
                }
                proxy_scheme = Some(value.to_vec());
            }
            SIZE1 if size1.is_none() => size1 = Some(read_uint(value)?),
            ECHO if echo.is_none() => {
                if !(ECHO_MIN_LEN..=ECHO_MAX_LEN).contains(&length) {
                    return Err(TransportError::new("CoAP option truncated"));
                }
                echo = Some(value.to_vec());
            }
            REQUEST_TAG if request_tag.is_none() => {
                if length > REQUEST_TAG_MAX_LEN {
                    return Err(TransportError::new("CoAP option truncated"));
                }
                request_tag = Some(value.to_vec());
            }
            OSCORE => {
                if oscore.is_some() || length > 255 {
                    return Err(TransportError::new("CoAP option truncated"));
                }
                oscore = Some(OscoreOption::parse(value)?);
            }
            OBSERVE | URI_PATH | CONTENT_FORMAT | MAX_AGE | BLOCK2 | BLOCK1 | SIZE2 | SIZE1
            | PROXY_URI | PROXY_SCHEME | ECHO | REQUEST_TAG => {}
            _ if number % 2 == 1 => {
                return Err(TransportError::new(format!(
                    "CoAP critical option {number}"
                )));
            }
            _ => {}
        }
    }
    if oscore.is_some() && payload.is_empty() {
        return Err(TransportError::new("CoAP option truncated"));
    }
    Ok(Packet {
        ty,
        code,
        message_id,
        end_id: message_id,
        token,
        payload,
        observe,
        uri_path,
        content_format,
        max_age,
        block1,
        block2,
        size1,
        size2,
        proxy_uri,
        proxy_scheme,
        echo,
        request_tag,
        oscore,
        oscore_request: None,
    })
}

/// Class E plaintext: code, inner options, and the payload marker when present.
///
/// Echo is inner when the caller set it. Request-Tag and OSCORE stay outside.
pub(crate) fn class_e_plaintext(
    code: u8,
    options: &WireOptions,
    payload: &[u8],
) -> Result<Vec<u8>, TransportError> {
    let inner = WireOptions {
        observe: options.observe,
        uri_path: options.uri_path.clone(),
        content_format_json: options.content_format_json,
        max_age: None,
        block1: options.block1.clone(),
        block2: options.block2.clone(),
        size1: None,
        size2: None,
        proxy_uri: None,
        proxy_scheme: None,
        echo: options.echo.clone(),
        request_tag: None,
        oscore: None,
    };
    let mut out = Vec::with_capacity(1 + payload.len() + 8);
    out.push(code);
    write_options(&mut out, &inner)?;
    if !payload.is_empty() {
        out.push(MARKER);
        out.extend_from_slice(payload);
    }
    Ok(out)
}

/// Rebuilds a CoAP packet from an OSCORE plaintext.
///
/// The outer token, message id, and type stay. Outer Echo and Request-Tag
/// replace anything the plaintext carried. The request binding is attached
/// for the response.
pub(crate) fn decode_plaintext(
    plaintext: &[u8],
    ty: u8,
    message_id: u16,
    token: &[u8],
    echo: Option<Vec<u8>>,
    request_tag: Option<Vec<u8>>,
    request: Option<OscoreRequest>,
) -> Result<Packet, TransportError> {
    if plaintext.is_empty() {
        return Err(TransportError::new("OSCORE plaintext is empty"));
    }
    if token.len() > 8 {
        return Err(TransportError::new("CoAP token must be at most 8 bytes"));
    }
    let mut synthetic = Vec::with_capacity(4 + token.len() + plaintext.len());
    synthetic.push((VERSION << 6) | ((ty & 0x03) << 4) | (token.len() as u8));
    synthetic.push(plaintext[0]);
    synthetic.extend_from_slice(&message_id.to_be_bytes());
    synthetic.extend_from_slice(token);
    synthetic.extend_from_slice(&plaintext[1..]);
    let mut packet = decode(&synthetic)?;
    packet.echo = echo;
    packet.request_tag = request_tag;
    packet.oscore = None;
    packet.oscore_request = request;
    Ok(packet)
}

fn encoded_len(
    token_len: usize,
    options: &WireOptions,
    payload: &[u8],
) -> Result<usize, TransportError> {
    let token = vec![0_u8; token_len];
    Ok(encode_with(TYPE_CON, CODE_POST, 1, &token, options, payload)?.len())
}

fn write_options(out: &mut Vec<u8>, options: &WireOptions) -> Result<(), TransportError> {
    let mut previous = 0_u16;
    if let Some(value) = options.observe {
        previous = write_option(out, previous, OBSERVE, &uint_bytes(value))?;
    }
    if let Some(oscore) = &options.oscore {
        let value = oscore.encode();
        if value.len() > 255 {
            return Err(TransportError::new("CoAP option truncated"));
        }
        previous = write_option(out, previous, OSCORE, &value)?;
    }
    if let Some(path) = &options.uri_path {
        previous = write_option(out, previous, URI_PATH, path)?;
    }
    if options.content_format_json {
        previous = write_option(out, previous, CONTENT_FORMAT, &uint_bytes(JSON_FORMAT))?;
    }
    if let Some(value) = options.max_age {
        previous = write_option(out, previous, MAX_AGE, &uint_bytes(value))?;
    }
    if let Some(block) = &options.block2 {
        previous = write_option(out, previous, BLOCK2, &block_bytes(block))?;
    }
    if let Some(block) = &options.block1 {
        previous = write_option(out, previous, BLOCK1, &block_bytes(block))?;
    }
    if let Some(size) = options.size2 {
        previous = write_option(out, previous, SIZE2, &uint_bytes(size))?;
    }
    if let Some(uri) = &options.proxy_uri {
        if uri.is_empty() {
            return Err(TransportError::new("CoAP option truncated"));
        }
        previous = write_option(out, previous, PROXY_URI, uri)?;
    }
    if let Some(scheme) = &options.proxy_scheme {
        if scheme.is_empty() {
            return Err(TransportError::new("CoAP option truncated"));
        }
        previous = write_option(out, previous, PROXY_SCHEME, scheme)?;
    }
    if let Some(size) = options.size1 {
        previous = write_option(out, previous, SIZE1, &uint_bytes(size))?;
    }
    if let Some(echo) = &options.echo {
        if !(ECHO_MIN_LEN..=ECHO_MAX_LEN).contains(&echo.len()) {
            return Err(TransportError::new("CoAP option truncated"));
        }
        previous = write_option(out, previous, ECHO, echo)?;
    }
    if let Some(tag) = &options.request_tag {
        if tag.len() > REQUEST_TAG_MAX_LEN {
            return Err(TransportError::new("CoAP option truncated"));
        }
        write_option(out, previous, REQUEST_TAG, tag)?;
    }
    Ok(())
}

fn write_option(
    out: &mut Vec<u8>,
    previous: u16,
    number: u16,
    value: &[u8],
) -> Result<u16, TransportError> {
    let delta = number
        .checked_sub(previous)
        .ok_or_else(|| TransportError::new("CoAP option truncated"))?;
    let (delta_nibble, delta_ext) = ext_bytes(delta)?;
    let length =
        u16::try_from(value.len()).map_err(|_| TransportError::new("CoAP option truncated"))?;
    let (len_nibble, len_ext) = ext_bytes(length)?;
    out.push((delta_nibble << 4) | len_nibble);
    out.extend_from_slice(&delta_ext);
    out.extend_from_slice(&len_ext);
    out.extend_from_slice(value);
    Ok(number)
}

fn ext_bytes(value: u16) -> Result<(u8, Vec<u8>), TransportError> {
    if value < 13 {
        Ok((value as u8, Vec::new()))
    } else if value < 269 {
        Ok((13, vec![(value - 13) as u8]))
    } else {
        Ok((14, (value - 269).to_be_bytes().to_vec()))
    }
}

fn ext_value(bytes: &[u8], cursor: &mut usize, nibble: u8) -> Result<u16, TransportError> {
    let truncated = || TransportError::new("CoAP option truncated");
    match nibble {
        0..=12 => Ok(u16::from(nibble)),
        13 => {
            let byte = *bytes.get(*cursor).ok_or_else(truncated)?;
            *cursor += 1;
            Ok(u16::from(byte) + 13)
        }
        14 => {
            if bytes.len() < *cursor + 2 {
                return Err(truncated());
            }
            let extra = u16::from_be_bytes([bytes[*cursor], bytes[*cursor + 1]]);
            *cursor += 2;
            extra.checked_add(269).ok_or_else(truncated)
        }
        _ => Err(TransportError::new("CoAP payload marker missing")),
    }
}

fn uint_bytes(value: u32) -> Vec<u8> {
    if value == 0 {
        return Vec::new();
    }
    let bytes = value.to_be_bytes();
    let start = bytes.iter().position(|byte| *byte != 0).unwrap_or(0);
    bytes[start..].to_vec()
}

/// Size1 matches the assembled body. Absence matches any length.
pub(crate) fn size1_matches(size1: Option<u32>, body_len: usize) -> bool {
    match size1 {
        None => true,
        Some(size) => match usize::try_from(size) {
            Ok(len) => len == body_len,
            Err(_) => false,
        },
    }
}

/// Size2 of an unprotected response. An empty body stays without the option.
/// The integer is the full body, including when Block2 later splits it.
pub(crate) fn set_response_size(options: &mut WireOptions, body: &[u8]) {
    options.size2 = if body.is_empty() {
        None
    } else {
        u32::try_from(body.len()).ok()
    };
}

fn read_uint(bytes: &[u8]) -> Result<u32, TransportError> {
    if bytes.len() > 4 {
        return Err(TransportError::new("CoAP option truncated"));
    }
    let mut value = 0_u32;
    for byte in bytes {
        value = (value << 8) | u32::from(*byte);
    }
    Ok(value)
}

fn block_bytes(block: &Block) -> Vec<u8> {
    let packed = (block.num << 4) | (u32::from(block.more) << 3) | u32::from(block.szx & 0x07);
    uint_bytes(packed)
}

fn parse_block(bytes: &[u8]) -> Result<Block, TransportError> {
    if bytes.len() > 3 {
        return Err(TransportError::new("CoAP option truncated"));
    }
    let packed = read_uint(bytes)?;
    Ok(Block {
        num: packed >> 4,
        more: packed & 0x08 != 0,
        szx: (packed & 0x07) as u8,
    })
}

fn tcp_rejected() -> TransportError {
    TransportError::new("CoAP TCP length is rejected")
}

/// One `coap+tcp` message. Len counts the body. The body is opaque, so a
/// `0xff` inside it is not a payload marker. Nibble 15 is a 32-bit length.
pub(crate) fn encode_coap_tcp(code: u8, token: &[u8], body: &[u8]) -> Result<Vec<u8>, TransportError> {
    if token.len() > 8 {
        return Err(tcp_rejected());
    }
    let (nibble, extended) = tcp_length_prefix(body.len())?;
    let tkl = u8::try_from(token.len()).map_err(|_| tcp_rejected())?;
    let mut out = Vec::with_capacity(1 + extended.len() + 1 + token.len() + body.len());
    out.push((nibble << 4) | tkl);
    out.extend_from_slice(&extended);
    out.push(code);
    out.extend_from_slice(token);
    out.extend_from_slice(body);
    Ok(out)
}

/// Code, token, and body. The body length is the number the prefix carried.
/// A short prefix, a short body, an extra byte, or TKL above 8 is rejected.
pub(crate) fn decode_coap_tcp(bytes: &[u8]) -> Result<(u8, Vec<u8>, Vec<u8>), TransportError> {
    let Some((head, rest)) = bytes.split_first() else {
        return Err(tcp_rejected());
    };
    let tkl = usize::from(head & 0x0f);
    if tkl > 8 {
        return Err(tcp_rejected());
    }
    let (body_len, rest) = tcp_body_len(head >> 4, rest)?;
    let total = tkl
        .checked_add(body_len)
        .and_then(|len| len.checked_add(1))
        .ok_or_else(tcp_rejected)?;
    if rest.len() != total {
        return Err(tcp_rejected());
    }
    let code = rest[0];
    let token = rest[1..1 + tkl].to_vec();
    let body = rest[1 + tkl..].to_vec();
    Ok((code, token, body))
}

fn tcp_length_prefix(body_len: usize) -> Result<(u8, Vec<u8>), TransportError> {
    let len = u64::try_from(body_len).map_err(|_| tcp_rejected())?;
    if len <= 12 {
        let nibble = u8::try_from(len).map_err(|_| tcp_rejected())?;
        return Ok((nibble, Vec::new()));
    }
    if len <= 268 {
        let byte = u8::try_from(len.checked_sub(13).ok_or_else(tcp_rejected)?).map_err(|_| tcp_rejected())?;
        return Ok((13, vec![byte]));
    }
    if len <= 65_804 {
        let extra = u16::try_from(len.checked_sub(269).ok_or_else(tcp_rejected)?).map_err(|_| tcp_rejected())?;
        return Ok((14, extra.to_be_bytes().to_vec()));
    }
    let extra = len.checked_sub(65_805).ok_or_else(tcp_rejected)?;
    let extra = u32::try_from(extra).map_err(|_| tcp_rejected())?;
    Ok((15, extra.to_be_bytes().to_vec()))
}

fn tcp_body_len(nibble: u8, bytes: &[u8]) -> Result<(usize, &[u8]), TransportError> {
    match nibble {
        0..=12 => Ok((usize::from(nibble), bytes)),
        13 => {
            let (byte, rest) = bytes.split_first().ok_or_else(tcp_rejected)?;
            Ok((usize::from(*byte) + 13, rest))
        }
        14 => {
            if bytes.len() < 2 {
                return Err(tcp_rejected());
            }
            let extra = u16::from_be_bytes([bytes[0], bytes[1]]);
            Ok((usize::from(extra) + 269, &bytes[2..]))
        }
        15 => {
            if bytes.len() < 4 {
                return Err(tcp_rejected());
            }
            let extra = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
            let len = u64::from(extra)
                .checked_add(65_805)
                .ok_or_else(tcp_rejected)?;
            let len = usize::try_from(len).map_err(|_| tcp_rejected())?;
            Ok((len, &bytes[4..]))
        }
        _ => Err(tcp_rejected()),
    }
}

/// Total frame size once the length prefix is complete.
///
/// `Ok(None)` means the prefix itself has not arrived. The body may still
/// be absent. TKL above 8 is rejected from the first byte.
pub(crate) fn tcp_frame_len(bytes: &[u8]) -> Result<Option<usize>, TransportError> {
    let Some((head, rest)) = bytes.split_first() else {
        return Ok(None);
    };
    let tkl = usize::from(head & 0x0f);
    if tkl > 8 {
        return Err(tcp_rejected());
    }
    let (body_len, extra) = match head >> 4 {
        nibble @ 0..=12 => (usize::from(nibble), 0_usize),
        13 => {
            let Some(byte) = rest.first() else {
                return Ok(None);
            };
            (usize::from(*byte) + 13, 1)
        }
        14 => {
            if rest.len() < 2 {
                return Ok(None);
            }
            let extra = u16::from_be_bytes([rest[0], rest[1]]);
            (usize::from(extra) + 269, 2)
        }
        15 => {
            if rest.len() < 4 {
                return Ok(None);
            }
            let extra = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]);
            let len = u64::from(extra)
                .checked_add(65_805)
                .ok_or_else(tcp_rejected)?;
            let len = usize::try_from(len).map_err(|_| tcp_rejected())?;
            (len, 4)
        }
        _ => return Err(tcp_rejected()),
    };
    let total = 1_usize
        .checked_add(extra)
        .and_then(|len| len.checked_add(1))
        .and_then(|len| len.checked_add(tkl))
        .and_then(|len| len.checked_add(body_len))
        .ok_or_else(tcp_rejected)?;
    Ok(Some(total))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn post_and_empty_ping_match_the_vectors() {
        let post = encode(TYPE_CON, CODE_POST, 0x1234, &[0xaa, 0xbb], b"{}").unwrap();
        assert_eq!(post, [0x42, 0x02, 0x12, 0x34, 0xaa, 0xbb, 0xff, b'{', b'}']);
        let ping = encode(TYPE_CON, CODE_EMPTY, 0x1234, &[], b"").unwrap();
        assert_eq!(ping, [0x40, 0x00, 0x12, 0x34]);
        let decoded = decode(&post).unwrap();
        assert_eq!(decoded.payload, b"{}");
        assert_eq!(decoded.token, [0xaa, 0xbb]);
        assert!(decode(&ping).unwrap().payload.is_empty());
    }

    #[test]
    fn uri_path_and_content_format_match_the_vector() {
        let options = WireOptions {
            uri_path: Some(b"rpc".to_vec()),
            content_format_json: true,
            ..WireOptions::default()
        };
        let bytes =
            encode_with(TYPE_CON, CODE_POST, 0x1234, &[0xaa, 0xbb], &options, b"{}").unwrap();
        assert_eq!(
            bytes,
            [
                0x42, 0x02, 0x12, 0x34, 0xaa, 0xbb, 0xb3, b'r', b'p', b'c', 0x11, 0x32, 0xff, b'{',
                b'}'
            ]
        );
        let packet = decode(&bytes).unwrap();
        assert_eq!(packet.uri_path.as_deref(), Some(b"rpc".as_slice()));
        assert_eq!(packet.content_format, Some(50));
        assert_eq!(packet.payload, b"{}");
        assert!(packet.observe.is_none());
        assert!(packet.block1.is_none());
        assert!(packet.block2.is_none());
    }

    #[test]
    fn empty_reset_matches_the_vector() {
        let reset = encode(TYPE_RST, CODE_EMPTY, 0x1234, &[], b"").unwrap();
        assert_eq!(reset, [0x70, 0x00, 0x12, 0x34]);
        let packet = decode(&reset).unwrap();
        assert_eq!(packet.ty, TYPE_RST);
        assert_eq!(packet.code, CODE_EMPTY);
        assert!(packet.token.is_empty());
        assert!(packet.payload.is_empty());
    }

    #[test]
    fn slash_stays_one_uri_path_segment() {
        let options = WireOptions {
            uri_path: Some(b"a/b".to_vec()),
            ..WireOptions::default()
        };
        let bytes = encode_with(TYPE_CON, CODE_POST, 1, &[0xaa], &options, b"{}").unwrap();
        let packet = decode(&bytes).unwrap();
        assert_eq!(packet.uri_path.as_deref(), Some(b"a/b".as_slice()));
    }

    #[test]
    fn observe_zero_is_an_empty_value() {
        let options = WireOptions {
            observe: Some(0),
            ..WireOptions::default()
        };
        let bytes = encode_with(TYPE_CON, CODE_POST, 1, &[], &options, b"{}").unwrap();
        assert_eq!(bytes[4], 0x60);
        assert_eq!(decode(&bytes).unwrap().observe, Some(0));
    }

    #[test]
    fn elective_option_is_skipped_and_critical_option_is_named() {
        let elective = [0x42, 0x02, 0x00, 0x01, 0xaa, 0xbb, 0x40, 0xff, b'{', b'}'];
        let packet = decode(&elective).unwrap();
        assert_eq!(packet.payload, b"{}");
        let critical = [0x42, 0x02, 0x00, 0x01, 0xaa, 0xbb, 0x10];
        assert_eq!(
            decode(&critical).unwrap_err().to_string(),
            "CoAP critical option 1"
        );
    }

    #[test]
    fn size1_and_size2_round_trip_in_number_order() {
        let options = WireOptions {
            block1: Some(Block {
                num: 0,
                more: false,
                szx: 0,
            }),
            size2: Some(2),
            size1: Some(2),
            echo: Some(vec![0xab]),
            ..WireOptions::default()
        };
        let bytes = encode_with(TYPE_CON, CODE_POST, 1, &[], &options, b"{}").unwrap();
        assert_eq!(
            option_numbers(&bytes),
            vec![super::BLOCK1, super::SIZE2, super::SIZE1, super::ECHO]
        );
        let packet = decode(&bytes).unwrap();
        assert_eq!(packet.size1, Some(2));
        assert_eq!(packet.size2, Some(2));
        assert_eq!(decode(&post_with(&[0xd0, 0x2f])).unwrap().size1, Some(0));
        assert_eq!(decode(&post_with(&[0xd0, 0x0f])).unwrap().size2, Some(0));
        assert_eq!(
            decode(&post_with(&[0xd5, 0x2f, 1, 2, 3, 4, 5]))
                .unwrap_err()
                .to_string(),
            "CoAP option truncated"
        );
        let plain = super::class_e_plaintext(CODE_POST, &options, b"{}").unwrap();
        let mut synthetic = vec![0x40, plain[0], 0x00, 0x01];
        synthetic.extend_from_slice(&plain[1..]);
        let inner = decode(&synthetic).unwrap();
        assert!(inner.size1.is_none());
        assert!(inner.size2.is_none());
        assert!(inner.block1.is_some());
        assert_eq!(inner.echo.as_deref(), Some(&[0xab][..]));
    }

    #[test]
    fn proxy_uri_is_after_size2_and_an_empty_value_is_truncated() {
        let options = WireOptions {
            size2: Some(2),
            proxy_uri: Some(b"coap://127.0.0.1/echo".to_vec()),
            proxy_scheme: Some(b"coap".to_vec()),
            size1: Some(2),
            ..WireOptions::default()
        };
        let bytes = encode_with(TYPE_CON, CODE_POST, 1, &[], &options, b"{}").unwrap();
        assert_eq!(
            option_numbers(&bytes),
            vec![
                super::SIZE2,
                super::PROXY_URI,
                super::PROXY_SCHEME,
                super::SIZE1
            ]
        );
        let packet = decode(&bytes).unwrap();
        assert_eq!(
            packet.proxy_uri.as_deref(),
            Some(b"coap://127.0.0.1/echo".as_slice())
        );
        assert_eq!(packet.proxy_scheme.as_deref(), Some(b"coap".as_slice()));
        let repeated = post_with(&[0xd2, 0x16, b'a', b'b', 0x02, b'c', b'd']);
        assert_eq!(decode(&repeated).unwrap().proxy_uri.as_deref(), Some(b"ab".as_slice()));
        assert_eq!(
            decode(&post_with(&[0xd0, 0x16])).unwrap_err().to_string(),
            "CoAP option truncated"
        );
        assert_eq!(
            decode(&post_with(&[0xd0, 0x1a])).unwrap_err().to_string(),
            "CoAP option truncated"
        );
        assert_eq!(
            decode(&post_with(&[0xd0, 0x18])).unwrap_err().to_string(),
            "CoAP critical option 37"
        );
        let empty = WireOptions {
            proxy_uri: Some(Vec::new()),
            ..WireOptions::default()
        };
        assert_eq!(
            encode_with(TYPE_CON, CODE_POST, 1, &[], &empty, b"{}")
                .unwrap_err()
                .to_string(),
            "CoAP option truncated"
        );
        let plain = super::class_e_plaintext(CODE_POST, &options, b"{}").unwrap();
        let mut synthetic = vec![0x40, plain[0], 0x00, 0x01];
        synthetic.extend_from_slice(&plain[1..]);
        let inner = decode(&synthetic).unwrap();
        assert!(inner.proxy_uri.is_none());
        assert!(inner.proxy_scheme.is_none());
        assert!(inner.size1.is_none());
        assert!(inner.size2.is_none());
    }

    #[test]
    fn max_age_keeps_the_first_uint_and_class_e_drops_it() {
        let options = WireOptions {
            content_format_json: true,
            max_age: Some(60),
            block2: Some(Block {
                num: 0,
                more: false,
                szx: 0,
            }),
            ..WireOptions::default()
        };
        let bytes = encode_with(TYPE_CON, CODE_POST, 1, &[], &options, b"{}").unwrap();
        assert_eq!(
            option_numbers(&bytes),
            vec![super::CONTENT_FORMAT, super::MAX_AGE, super::BLOCK2]
        );
        let packet = decode(&bytes).unwrap();
        assert_eq!(packet.content_format, Some(50));
        assert_eq!(packet.max_age, Some(60));
        assert!(packet.block2.is_some());

        let zero = encode_with(
            TYPE_CON,
            CODE_POST,
            1,
            &[0xaa, 0xbb],
            &WireOptions {
                max_age: Some(0),
                ..WireOptions::default()
            },
            b"{}",
        )
        .unwrap();
        assert_eq!(zero, post_with(&[0xd0, 0x01]));
        assert_eq!(decode(&zero).unwrap().max_age, Some(0));
        assert_eq!(
            decode(&post_with(&[0xd4, 0x01, 1, 2, 3, 4])).unwrap().max_age,
            Some(0x0102_0304)
        );
        assert_eq!(
            decode(&post_with(&[0xd5, 0x01, 1, 2, 3, 4, 5]))
                .unwrap_err()
                .to_string(),
            "CoAP option truncated"
        );

        let alone = encode_with(
            TYPE_CON,
            CODE_POST,
            1,
            &[],
            &WireOptions {
                max_age: Some(60),
                ..WireOptions::default()
            },
            b"{}",
        )
        .unwrap();
        let marker = alone.iter().position(|byte| *byte == 0xff).unwrap();
        let mut repeated = alone[..marker].to_vec();
        repeated.extend_from_slice(&[0x01, 0x07]);
        repeated.extend_from_slice(&alone[marker..]);
        assert_eq!(decode(&repeated).unwrap().max_age, Some(60));

        let skipped = decode(&post_with(&[0x40])).unwrap();
        assert!(skipped.max_age.is_none());
        assert_eq!(skipped.payload, b"{}");
        assert_eq!(
            decode(&post_with(&[0x10])).unwrap_err().to_string(),
            "CoAP critical option 1"
        );
        assert!(decode(&post_with(&[])).unwrap().max_age.is_none());

        let plain = super::class_e_plaintext(CODE_POST, &options, b"{}").unwrap();
        let mut synthetic = vec![0x40, plain[0], 0x00, 0x01];
        synthetic.extend_from_slice(&plain[1..]);
        let inner = decode(&synthetic).unwrap();
        assert!(inner.max_age.is_none());
        assert_eq!(inner.content_format, Some(50));
        assert!(inner.block2.is_some());

        let response = encode_with(
            TYPE_ACK,
            CODE_CONTENT,
            4,
            &[0x01],
            &WireOptions {
                content_format_json: true,
                ..WireOptions::default()
            },
            b"{}",
        )
        .unwrap();
        assert!(!option_numbers(&response).contains(&super::MAX_AGE));
    }

    #[test]
    fn codec_errors_use_the_fixed_sentences() {
        assert_eq!(
            encode(TYPE_CON, CODE_POST, 1, &[0; 9], b"{}")
                .unwrap_err()
                .to_string(),
            "CoAP token must be at most 8 bytes"
        );
        assert_eq!(
            decode(&[0x42, 0x02, 0x12]).unwrap_err().to_string(),
            "CoAP packet too short"
        );
        assert_eq!(
            decode(&[0x02, 0x02, 0x12, 0x34]).unwrap_err().to_string(),
            "unsupported CoAP version 0"
        );
        assert_eq!(
            decode(&[0x42, 0x02, 0x12, 0x34, 0xaa])
                .unwrap_err()
                .to_string(),
            "CoAP packet truncated before token"
        );
        assert_eq!(
            decode(&[0x42, 0x02, 0x12, 0x34, 0xaa, 0xbb, 0x01])
                .unwrap_err()
                .to_string(),
            "CoAP option truncated"
        );
        assert_eq!(
            decode(&[0x42, 0x02, 0x12, 0x34, 0xaa, 0xbb, 0xf0])
                .unwrap_err()
                .to_string(),
            "CoAP payload marker missing"
        );
        assert_eq!(
            decode(&[0x49, 0x02, 0x12, 0x34]).unwrap_err().to_string(),
            "CoAP token must be at most 8 bytes"
        );
        assert_eq!(
            decode(&[0x40, 0x02, 0x00, 0x01, 0xe0, 0xfe, 0xf3])
                .unwrap_err()
                .to_string(),
            "CoAP option truncated"
        );
        assert_eq!(
            decode(&[0x40, 0x02, 0x00, 0x01, 0xe0, 0xff, 0xff])
                .unwrap_err()
                .to_string(),
            "CoAP option truncated"
        );
        assert_eq!(
            decode(&[0x40, 0x02, 0x00, 0x01, 0xe0, 0xfe, 0xf2])
                .unwrap_err()
                .to_string(),
            "CoAP critical option 65535"
        );
    }

    #[test]
    fn small_body_has_no_block_and_a_large_body_rejoins() {
        let small = split_body(2, WireOptions::default(), b"{}", true).unwrap();
        assert_eq!(small.len(), 1);
        assert!(small[0].0.block1.is_none());
        let body = vec![b'x'; 5000];
        let base = WireOptions {
            uri_path: Some(b"rpc".to_vec()),
            content_format_json: true,
            ..WireOptions::default()
        };
        let pieces = split_body(2, base, &body, true).unwrap();
        assert!(pieces.len() > 1);
        let mut assembly = BlockAssembly::default();
        let mut joined = None;
        for (index, (options, chunk)) in pieces.iter().enumerate() {
            let bytes = encode_with(
                TYPE_CON,
                CODE_POST,
                index as u16 + 1,
                &[0xaa, 0xbb],
                options,
                chunk,
            )
            .unwrap();
            assert!(bytes.len() <= MAX_PACKET);
            let packet = decode(&bytes).unwrap();
            let block = packet.block1.clone().unwrap();
            assert_eq!(block.num, index as u32);
            assert_eq!(block.more, index + 1 != pieces.len());
            assert_eq!(packet.uri_path.as_deref(), Some(b"rpc".as_slice()));
            assert_eq!(packet.content_format, Some(50));
            joined = assembly.push(&block, packet.payload);
        }
        assert_eq!(joined.as_deref(), Some(body.as_slice()));
    }

    #[test]
    fn a_body_over_1152_is_not_one_datagram() {
        let body = vec![b'x'; 1152];
        let pieces = split_body(0, WireOptions::default(), &body, true).unwrap();
        assert!(pieces.len() > 1);
        for (options, chunk) in &pieces {
            let bytes = encode_with(TYPE_CON, CODE_POST, 1, &[], options, chunk).unwrap();
            assert!(bytes.len() <= MAX_PACKET);
        }
    }

    #[test]
    fn a_gapped_block_row_is_not_a_document() {
        let mut assembly = BlockAssembly::default();
        let zero = Block {
            num: 0,
            more: true,
            szx: 4,
        };
        let two = Block {
            num: 2,
            more: false,
            szx: 4,
        };
        let one = Block {
            num: 1,
            more: true,
            szx: 4,
        };
        assert!(assembly.push(&zero, b"aa".to_vec()).is_none());
        assert!(assembly.push(&two, b"cc".to_vec()).is_none());
        let joined = assembly.push(&one, b"bb".to_vec()).expect("gap filled");
        assert_eq!(joined, b"aabbcc");
        let again = assembly.push(&two, b"zz".to_vec()).expect("same end");
        assert_eq!(again, b"aabbcc");
    }

    fn post_with(option: &[u8]) -> Vec<u8> {
        let mut bytes = vec![0x42, 0x02, 0x00, 0x01, 0xaa, 0xbb];
        bytes.extend_from_slice(option);
        bytes.extend_from_slice(&[0xff, b'{', b'}']);
        bytes
    }

    fn option_numbers(bytes: &[u8]) -> Vec<u16> {
        let tkl = usize::from(bytes[0] & 0x0f);
        let mut rest = &bytes[4 + tkl..];
        let mut previous = 0_u16;
        let mut numbers = Vec::new();
        while !rest.is_empty() && rest[0] != 0xff {
            let delta_nibble = rest[0] >> 4;
            let len_nibble = rest[0] & 0x0f;
            let mut cursor = 1_usize;
            let delta = take_ext(rest, &mut cursor, delta_nibble);
            let length = usize::from(take_ext(rest, &mut cursor, len_nibble));
            rest = &rest[cursor + length..];
            previous = previous.checked_add(delta).expect("option number");
            numbers.push(previous);
        }
        numbers
    }

    fn take_ext(bytes: &[u8], cursor: &mut usize, nibble: u8) -> u16 {
        match nibble {
            0..=12 => u16::from(nibble),
            13 => {
                let value = u16::from(bytes[*cursor]) + 13;
                *cursor += 1;
                value
            }
            14 => {
                let extra = u16::from_be_bytes([bytes[*cursor], bytes[*cursor + 1]]);
                *cursor += 2;
                extra + 269
            }
            _ => panic!("option nibble 15"),
        }
    }

    #[test]
    fn echo_option_and_request_tag_round_trip() {
        let options = WireOptions {
            block1: Some(Block {
                num: 3,
                more: true,
                szx: 1,
            }),
            echo: Some(vec![0xab]),
            request_tag: Some(vec![0xcd, 0xce]),
            ..WireOptions::default()
        };
        let bytes = encode_with(TYPE_CON, CODE_POST, 9, &[0xaa], &options, b"xy").unwrap();
        assert_eq!(
            option_numbers(&bytes),
            vec![super::BLOCK1, super::ECHO, super::REQUEST_TAG]
        );
        let packet = decode(&bytes).unwrap();
        assert_eq!(packet.block1.as_ref().unwrap().num, 3);
        assert_eq!(packet.echo.as_deref(), Some(&[0xab][..]));
        assert_eq!(packet.request_tag.as_deref(), Some(&[0xcd, 0xce][..]));

        let one = post_with(&[0xd1, 0xef, 0x7e]);
        assert_eq!(decode(&one).unwrap().echo.as_deref(), Some(&[0x7e][..]));
        let mut forty = vec![0xdd, 0xef, 27];
        forty.extend(std::iter::repeat_n(0x7e, 40));
        assert_eq!(decode(&post_with(&forty)).unwrap().echo.unwrap().len(), 40);
        assert!(decode(&post_with(&[0xd0, 0xef])).is_err());
        let mut too_long = vec![0xdd, 0xef, 28];
        too_long.extend(std::iter::repeat_n(0x7e, 41));
        assert!(decode(&post_with(&too_long)).is_err());

        let encoded_one = encode_with(
            TYPE_CON,
            CODE_POST,
            1,
            &[0xaa, 0xbb],
            &WireOptions {
                echo: Some(vec![0x7e]),
                ..WireOptions::default()
            },
            b"{}",
        )
        .unwrap();
        assert_eq!(encoded_one, one);
        let encoded_forty = encode_with(
            TYPE_CON,
            CODE_POST,
            1,
            &[0xaa, 0xbb],
            &WireOptions {
                echo: Some(vec![0x7e; 40]),
                ..WireOptions::default()
            },
            b"{}",
        )
        .unwrap();
        assert_eq!(
            decode(&encoded_forty).unwrap().echo.as_deref(),
            Some(&[0x7e; 40][..])
        );

        let empty_tag = post_with(&[0xe0, 0x00, 0x17]);
        assert_eq!(
            decode(&empty_tag).unwrap().request_tag.as_deref(),
            Some(&[][..])
        );
        let mut eight = vec![0xe8, 0x00, 0x17];
        eight.extend(std::iter::repeat_n(0x11, 8));
        assert_eq!(decode(&post_with(&eight)).unwrap().request_tag.unwrap().len(), 8);
        let mut nine = vec![0xe9, 0x00, 0x17];
        nine.extend(std::iter::repeat_n(0x11, 9));
        assert!(decode(&post_with(&nine)).is_err());
        let written_empty = encode_with(
            TYPE_CON,
            CODE_POST,
            1,
            &[0xaa, 0xbb],
            &WireOptions {
                request_tag: Some(Vec::new()),
                ..WireOptions::default()
            },
            b"{}",
        )
        .unwrap();
        assert_eq!(written_empty, empty_tag);
        let missing = encode_with(
            TYPE_CON,
            CODE_POST,
            1,
            &[0xaa, 0xbb],
            &WireOptions::default(),
            b"{}",
        )
        .unwrap();
        assert!(decode(&missing).unwrap().request_tag.is_none());
        assert_ne!(missing, written_empty);

        let repeated_echo = decode(&post_with(&[0xd1, 0xef, 0x11, 0x01, 0x22])).unwrap();
        assert_eq!(repeated_echo.echo.as_deref(), Some(&[0x11][..]));
        let repeated_tag = decode(&post_with(&[0xe1, 0x00, 0x17, 0x01, 0x01, 0x02])).unwrap();
        assert_eq!(repeated_tag.request_tag.as_deref(), Some(&[0x01][..]));

        let elective = decode(&post_with(&[0x40])).unwrap();
        assert_eq!(elective.payload, b"{}");
        assert!(elective.echo.is_none());
        assert!(elective.request_tag.is_none());
        assert_eq!(
            decode(&post_with(&[0x10])).unwrap_err().to_string(),
            "CoAP critical option 1"
        );

        let response = encode_with(
            TYPE_ACK,
            CODE_CONTENT,
            4,
            &[0x01],
            &WireOptions {
                content_format_json: true,
                echo: Some(vec![0xab]),
                ..WireOptions::default()
            },
            b"{}",
        )
        .unwrap();
        let numbers = option_numbers(&response);
        assert!(numbers.contains(&super::ECHO));
        assert!(!numbers.contains(&super::REQUEST_TAG));
        assert!(decode(&response).unwrap().request_tag.is_none());
    }

    fn tcp_message(bytes: &[u8]) -> String {
        decode_coap_tcp(bytes).unwrap_err().to_string()
    }

    #[test]
    fn coap_tcp_length_prefix_matches_the_body() {
        let message = "CoAP TCP length is rejected";
        let figure = encode_coap_tcp(0x43, &[0x7f], &[]).unwrap();
        assert_eq!(figure, [0x01, 0x43, 0x7f]);
        assert_eq!(decode_coap_tcp(&figure).unwrap(), (0x43, vec![0x7f], vec![]));
        assert_eq!(decode_coap_tcp(&figure).unwrap().2.len(), 0);

        assert_eq!(encode_coap_tcp(0xE1, &[], &[]).unwrap(), [0x00, 0xE1]);
        let sized = encode_coap_tcp(0xE1, &[], &[0x22, 0x04, 0x80]).unwrap();
        assert_eq!(sized, [0x30, 0xE1, 0x22, 0x04, 0x80]);
        assert_ne!(sized, [0x00, 0xE1, 0x22, 0x04, 0x80]);
        assert_eq!(decode_coap_tcp(&sized).unwrap().2.len(), 3);

        let ping = encode_coap_tcp(0xE2, &[0x42], &[0x11, 0x11, 0x11]).unwrap();
        assert_eq!(ping, [0x31, 0xE2, 0x42, 0x11, 0x11, 0x11]);
        assert_eq!(
            decode_coap_tcp(&ping).unwrap(),
            (0xE2, vec![0x42], vec![0x11, 0x11, 0x11])
        );

        let twelve = vec![0x11_u8; 12];
        let frame = encode_coap_tcp(0x45, &[], &twelve).unwrap();
        assert_eq!(frame[0], 0xc0);
        assert_eq!(&frame[1..], {
            let mut body = vec![0x45];
            body.extend_from_slice(&twelve);
            body
        }.as_slice());

        let thirteen = vec![0xab_u8; 13];
        let frame = encode_coap_tcp(0xE2, &[0x42], &thirteen).unwrap();
        assert_eq!(&frame[..4], &[0xd1, 0x00, 0xe2, 0x42]);
        assert_eq!(&frame[4..], thirteen.as_slice());
        assert_eq!(decode_coap_tcp(&frame).unwrap().2.len(), 13);

        let body = vec![0x11_u8; 268];
        let frame = encode_coap_tcp(0x45, &[], &body).unwrap();
        assert_eq!(&frame[..3], &[0xd0, 0xff, 0x45]);
        assert_eq!(decode_coap_tcp(&frame).unwrap().2, body);

        let body = vec![0x11_u8; 269];
        let frame = encode_coap_tcp(0x45, &[], &body).unwrap();
        assert_eq!(&frame[..4], &[0xe0, 0x00, 0x00, 0x45]);
        assert_eq!(decode_coap_tcp(&frame).unwrap().2, body);

        let body = vec![0x11_u8; 65_804];
        let frame = encode_coap_tcp(0x45, &[], &body).unwrap();
        assert_eq!(&frame[..4], &[0xe0, 0xff, 0xff, 0x45]);
        assert_eq!(decode_coap_tcp(&frame).unwrap().2.len(), 65_804);

        let body = vec![0x11_u8; 65_805];
        let frame = encode_coap_tcp(0x45, &[], &body).unwrap();
        assert_eq!(&frame[..6], &[0xf0, 0x00, 0x00, 0x00, 0x00, 0x45]);
        assert_eq!(decode_coap_tcp(&frame).unwrap().2.len(), 65_805);

        let opaque = encode_coap_tcp(0x45, &[], &[0xff, 0x11]).unwrap();
        assert_eq!(decode_coap_tcp(&opaque).unwrap().2, vec![0xff, 0x11]);

        assert_eq!(tcp_message(&[]), message);
        assert_eq!(tcp_message(&[0xd0]), message);
        assert_eq!(tcp_message(&[0xe0, 0x00]), message);
        assert_eq!(tcp_message(&[0xf0, 0x00, 0x00, 0x00]), message);
        assert_eq!(tcp_message(&[0x01, 0x43]), message);
        assert_eq!(tcp_message(&[0x01, 0x43, 0x7f, 0x00]), message);
        assert_eq!(
            tcp_message(&[0x09, 0x45, 0, 0, 0, 0, 0, 0, 0, 0, 0]),
            message
        );
        assert_eq!(tcp_message(&ping[..ping.len() - 1]), message);
        assert_eq!(
            encode_coap_tcp(0x45, &[0x7f; 9], &[]).unwrap_err().to_string(),
            message
        );
        assert_eq!(MAX_PACKET, 1152);
    }
}
