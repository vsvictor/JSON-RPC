//! Client and correlation ids. Sixteen CSPRNG bytes, rendered `8-4-4-4-12`.

use json_rpc_transport::TransportError;

pub(crate) fn new_id() -> Result<String, TransportError> {
    let mut bytes = [0_u8; 16];
    getrandom::getrandom(&mut bytes).map_err(|_| TransportError::new("random source failed"))?;
    Ok(format_id(&bytes))
}

pub(crate) fn format_id(bytes: &[u8; 16]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(36);
    for (index, byte) in bytes.iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            out.push('-');
        }
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_use_lowercase_8_4_4_4_12() {
        let bytes = [
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x10, 0x32, 0x54, 0x76, 0x98, 0xba,
            0xdc, 0xfe,
        ];
        assert_eq!(format_id(&bytes), "01234567-89ab-cdef-1032-547698badcfe");
        let live = new_id().unwrap();
        assert_eq!(live.len(), 36);
        assert_eq!(live.as_bytes()[8], b'-');
        assert_eq!(live.as_bytes()[13], b'-');
        assert_eq!(live.as_bytes()[18], b'-');
        assert_eq!(live.as_bytes()[23], b'-');
        assert!(
            live.bytes()
                .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
        );
        assert_ne!(live, new_id().unwrap());
    }
}
