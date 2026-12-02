//! One IPFIX export association.
//!
//! The message is RFC 7011 version 10: one template set and one data
//! record. The template carries one information element, and the record
//! carries its value. RFC 6526 sends that template and the record on
//! `stream` of this association. This type is not the JSON-RPC
//! association, and [`IpfixExporter::export`] does not open a socket.
//! The session reader and writer do not call it.
//! [`crate::refuse_ipfix_export`] still refuses a document and does not
//! encode this message.

use std::io;

/// RFC 7011 version field. The octets on the wire are `00 0a`.
pub const IPFIX_VERSION: u16 = 0x000a;

/// Set ID of a Template Set.
const TEMPLATE_SET_ID: u16 = 2;

/// Data Set IDs below this value are reserved for set types.
const MIN_TEMPLATE_ID: u16 = 256;

/// Field length that RFC 7011 uses for a variable-length element.
const VARIABLE_LENGTH: u16 = 65535;

/// High bit of an information element that carries an enterprise number.
const ENTERPRISE_BIT: u16 = 0x8000;

const HEADER_LEN: u16 = 16;
const TEMPLATE_SET_LEN: u16 = 12;

/// One template set and the single data record that uses it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IpfixRecord {
    /// Seconds since 1970-01-01 from the message header.
    pub export_time: u32,
    /// Data records sent for this domain before this message.
    pub sequence: u32,
    /// Observation domain from the message header.
    pub domain: u32,
    /// Template ID. It is also the Data Set ID.
    pub template_id: u16,
    /// The one information element in the template.
    pub element_id: u16,
    /// Value of that element. Its length is the template field length.
    pub value: Vec<u8>,
}

/// Export association for one IPFIX template.
///
/// `stream` belongs to this association. The template and its data record
/// share that stream. Stream 0 of a JSON-RPC session is a different
/// association and is not a field of this type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IpfixExporter {
    stream: u16,
    export_time: u32,
    sequence: u32,
    domain: u32,
}

impl IpfixExporter {
    /// `stream` is the SCTP stream of this export association.
    pub fn new(stream: u16, export_time: u32, sequence: u32, domain: u32) -> Self {
        Self {
            stream,
            export_time,
            sequence,
            domain,
        }
    }

    /// Stream of this export association.
    pub fn stream(&self) -> u16 {
        self.stream
    }

    /// Encode one template and one data record.
    ///
    /// The template has one information element. The record's value is
    /// `value`. This function does not open a socket.
    ///
    /// # Errors
    ///
    /// Returns an error when the template id is below 256, the element
    /// asks for an enterprise number, or the value is not one fixed field.
    pub fn export(&self, template_id: u16, element_id: u16, value: &[u8]) -> io::Result<Vec<u8>> {
        if template_id < MIN_TEMPLATE_ID {
            return Err(invalid("IPFIX template id is below 256"));
        }
        if element_id & ENTERPRISE_BIT != 0 {
            return Err(invalid("IPFIX enterprise element is not in this message"));
        }
        let Some(value_len) = u16::try_from(value.len()).ok() else {
            return Err(invalid("IPFIX field does not fit in the message"));
        };
        if value_len == 0 || value_len == VARIABLE_LENGTH {
            return Err(invalid("IPFIX field length does not match a fixed value"));
        }
        let Some(data_set_len) = 4u16.checked_add(value_len) else {
            return Err(invalid("IPFIX field does not fit in the message"));
        };
        let Some(total) = HEADER_LEN
            .checked_add(TEMPLATE_SET_LEN)
            .and_then(|sum| sum.checked_add(data_set_len))
        else {
            return Err(invalid("IPFIX field does not fit in the message"));
        };
        let mut bytes = Vec::with_capacity(usize::from(total));
        push_u16(&mut bytes, IPFIX_VERSION);
        push_u16(&mut bytes, total);
        push_u32(&mut bytes, self.export_time);
        push_u32(&mut bytes, self.sequence);
        push_u32(&mut bytes, self.domain);
        push_u16(&mut bytes, TEMPLATE_SET_ID);
        push_u16(&mut bytes, TEMPLATE_SET_LEN);
        push_u16(&mut bytes, template_id);
        push_u16(&mut bytes, 1);
        push_u16(&mut bytes, element_id);
        push_u16(&mut bytes, value_len);
        push_u16(&mut bytes, template_id);
        push_u16(&mut bytes, data_set_len);
        bytes.extend_from_slice(value);
        Ok(bytes)
    }
}

impl IpfixRecord {
    /// Read one template and its one data record.
    ///
    /// # Errors
    ///
    /// Returns an error when `bytes` is not that message.
    pub fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() < usize::from(HEADER_LEN) {
            return Err(malformed("IPFIX message is truncated"));
        }
        let version = read_u16(bytes, 0)?;
        if version != IPFIX_VERSION {
            return Err(malformed("IPFIX version is not 10"));
        }
        let length = read_u16(bytes, 2)?;
        if usize::from(length) != bytes.len() {
            return Err(malformed("IPFIX length does not match the message"));
        }
        let export_time = read_u32(bytes, 4)?;
        let sequence = read_u32(bytes, 8)?;
        let domain = read_u32(bytes, 12)?;
        let set_id = read_u16(bytes, 16)?;
        let set_len = read_u16(bytes, 18)?;
        if set_id != TEMPLATE_SET_ID || set_len != TEMPLATE_SET_LEN {
            return Err(one_record());
        }
        let template_id = read_u16(bytes, 20)?;
        let field_count = read_u16(bytes, 22)?;
        let element_id = read_u16(bytes, 24)?;
        let field_length = read_u16(bytes, 26)?;
        if template_id < MIN_TEMPLATE_ID || field_count != 1 || element_id & ENTERPRISE_BIT != 0 {
            return Err(one_record());
        }
        let data_id = read_u16(bytes, 28)?;
        let data_len = read_u16(bytes, 30)?;
        let Some(expected) = 4u16.checked_add(field_length) else {
            return Err(one_record());
        };
        if data_id != template_id || data_len != expected {
            return Err(one_record());
        }
        let value_at: usize = 32;
        let Some(value_end) = value_at.checked_add(usize::from(field_length)) else {
            return Err(malformed("IPFIX message is truncated"));
        };
        if value_end != bytes.len() {
            return Err(one_record());
        }
        let Some(value) = bytes.get(value_at..value_end) else {
            return Err(malformed("IPFIX message is truncated"));
        };
        Ok(Self {
            export_time,
            sequence,
            domain,
            template_id,
            element_id,
            value: value.to_vec(),
        })
    }
}

fn one_record() -> io::Error {
    malformed("IPFIX message is not one template and one data record")
}

fn invalid(text: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, text)
}

fn malformed(text: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, text)
}

fn push_u16(bytes: &mut Vec<u8>, value: u16) {
    bytes.extend_from_slice(&value.to_be_bytes());
}

fn push_u32(bytes: &mut Vec<u8>, value: u32) {
    bytes.extend_from_slice(&value.to_be_bytes());
}

fn read_u16(bytes: &[u8], at: usize) -> io::Result<u16> {
    let Some(end) = at.checked_add(2) else {
        return Err(malformed("IPFIX message is truncated"));
    };
    let Some(slice) = bytes.get(at..end) else {
        return Err(malformed("IPFIX message is truncated"));
    };
    let mut raw = [0_u8; 2];
    raw.copy_from_slice(slice);
    Ok(u16::from_be_bytes(raw))
}

fn read_u32(bytes: &[u8], at: usize) -> io::Result<u32> {
    let Some(end) = at.checked_add(4) else {
        return Err(malformed("IPFIX message is truncated"));
    };
    let Some(slice) = bytes.get(at..end) else {
        return Err(malformed("IPFIX message is truncated"));
    };
    let mut raw = [0_u8; 4];
    raw.copy_from_slice(slice);
    Ok(u32::from_be_bytes(raw))
}

#[cfg(test)]
mod tests {
    use super::{IPFIX_VERSION, IpfixExporter, IpfixRecord};

    /// Stream 0 of the JSON-RPC session. The export association does not use it.
    const JSON_RPC_SESSION_STREAM: u16 = 0;

    #[test]
    fn one_template_and_one_data_record_roundtrip() {
        let exporter = IpfixExporter::new(1, 1, 0, 7);
        let value = [1_u8, 2, 3, 4];
        let bytes = exporter.export(256, 123, &value).unwrap();
        assert_eq!(
            bytes,
            [
                0x00, 0x0a, 0x00, 0x24, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x07, 0x00, 0x02, 0x00, 0x0c, 0x01, 0x00, 0x00, 0x01, 0x00, 0x7b, 0x00, 0x04,
                0x01, 0x00, 0x00, 0x08, 0x01, 0x02, 0x03, 0x04,
            ]
        );
        assert_eq!(u16::from_be_bytes([bytes[0], bytes[1]]), IPFIX_VERSION);
        let record = IpfixRecord::decode(&bytes).unwrap();
        assert_eq!(record.value, value);
        assert_eq!(record.element_id, 123);
        assert_eq!(record.template_id, 256);
        assert_eq!(record.export_time, 1);
        assert_eq!(record.sequence, 0);
        assert_eq!(record.domain, 7);
        assert_eq!(exporter.stream(), 1);
        assert_ne!(exporter.stream(), JSON_RPC_SESSION_STREAM);
        assert!(IpfixRecord::decode(&bytes[..bytes.len() - 1]).is_err());
    }
}
