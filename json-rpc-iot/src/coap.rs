//! CoAP header subset. Version 1, a token, options, and an optional payload marker.
//!
//! Known options are Observe, Uri-Path, Content-Format, Block1, and Block2.
//! An even unknown option is skipped. An odd unknown option is rejected.
//! This parser does not read DTLS records. An enabled session decrypts with
//! the `dtls` crate first, and these bytes are then the CoAP header. A nibble
//! 15 that is not the byte `0xff` is
//! `CoAP payload marker missing`.

use std::collections::HashMap;

use json_rpc_transport::TransportError;

pub(crate) const MAX_PACKET: usize = 1152;
pub(crate) const CODE_EMPTY: u8 = 0;
pub(crate) const CODE_POST: u8 = 2;
pub(crate) const CODE_CONTENT: u8 = 69;
pub(crate) const TYPE_CON: u8 = 0;
pub(crate) const TYPE_NON: u8 = 1;
pub(crate) const TYPE_ACK: u8 = 2;
pub(crate) const TYPE_RST: u8 = 3;

const VERSION: u8 = 1;
const MARKER: u8 = 0xff;
const OBSERVE: u16 = 6;
const URI_PATH: u16 = 11;
const CONTENT_FORMAT: u16 = 12;
const BLOCK2: u16 = 23;
const BLOCK1: u16 = 27;
const JSON_FORMAT: u32 = 50;
const MAX_BLOCK_PARTS: usize = 16_384;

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
    pub block1: Option<Block>,
    pub block2: Option<Block>,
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
    pub block1: Option<Block>,
    pub block2: Option<Block>,
}

#[derive(Debug, Default)]
pub(crate) struct BlockAssembly {
    parts: HashMap<u32, Vec<u8>>,
    end: Option<u32>,
    ready: Option<Vec<u8>>,
    poison: bool,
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
    let mut block1 = None;
    let mut block2 = None;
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
            BLOCK2 if block2.is_none() => block2 = Some(parse_block(value)?),
            BLOCK1 if block1.is_none() => block1 = Some(parse_block(value)?),
            OBSERVE | URI_PATH | CONTENT_FORMAT | BLOCK2 | BLOCK1 => {}
            _ if number % 2 == 1 => {
                return Err(TransportError::new(format!(
                    "CoAP critical option {number}"
                )));
            }
            _ => {}
        }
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
        block1,
        block2,
    })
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
    if let Some(path) = &options.uri_path {
        previous = write_option(out, previous, URI_PATH, path)?;
    }
    if options.content_format_json {
        previous = write_option(out, previous, CONTENT_FORMAT, &uint_bytes(JSON_FORMAT))?;
    }
    if let Some(block) = &options.block2 {
        previous = write_option(out, previous, BLOCK2, &block_bytes(block))?;
    }
    if let Some(block) = &options.block1 {
        write_option(out, previous, BLOCK1, &block_bytes(block))?;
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
}
