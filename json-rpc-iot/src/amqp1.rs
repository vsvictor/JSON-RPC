//! AMQP 1.0 frames the caller asked for. The linked client stays 0-9-1.
//! These functions do not open a socket and do not call lapin.

use json_rpc_transport::TransportError;

/// Link role on an AMQP 1.0 attach. There is no [`Default`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Amqp1Role {
    /// Wire boolean false, `0x42`.
    Sender,
    /// Wire boolean true, `0x41`.
    Receiver,
}

/// Protocol header `AMQP` 0 1 0 0. SASL protocol id 3 is not written.
pub fn encode_amqp1_header() -> [u8; 8] {
    *b"AMQP\x00\x01\x00\x00"
}

/// Open with only the container-id. The frame channel is 0.
///
/// `max-frame-size` stays absent. This function does not open a socket.
///
/// # Errors
///
/// [`TransportError`] `AMQP container id is empty` when `container_id` is
/// empty, `AMQP container id is rejected` when it contains a zero byte, and
/// `AMQP frame is too long` when the frame size or the list32 size does not
/// fit in a `u32`. The error text does not include the container id.
pub fn encode_amqp1_open(container_id: &str) -> Result<Vec<u8>, TransportError> {
    reject_text(
        container_id,
        "AMQP container id is empty",
        "AMQP container id is rejected",
    )?;
    let mut elements = Vec::new();
    push_str(&mut elements, container_id)?;
    frame(0, 0x10, 1, &elements)
}

/// Begin. `remote-channel` is null and `next-outgoing-id` is 0.
///
/// The windows are the caller's values. Session state is not stored.
/// This function does not open a socket.
///
/// # Errors
///
/// [`TransportError`] `AMQP frame is too long` when the frame size or the
/// list32 size does not fit in a `u32`.
pub fn encode_amqp1_begin(
    channel: u16,
    incoming_window: u32,
    outgoing_window: u32,
) -> Result<Vec<u8>, TransportError> {
    let mut elements = Vec::new();
    elements.push(0x40);
    push_uint(&mut elements, 0);
    push_uint(&mut elements, incoming_window);
    push_uint(&mut elements, outgoing_window);
    frame(channel, 0x11, 4, &elements)
}

/// Attach with name, handle, and role. Source and target stay absent.
///
/// This function does not open a socket and does not write a `WSU2` envelope.
///
/// # Errors
///
/// [`TransportError`] `AMQP link name is empty` when `name` is empty,
/// `AMQP link name is rejected` when it contains a zero byte, and
/// `AMQP frame is too long` when the frame size or the list32 size does not
/// fit in a `u32`. The error text does not include the name.
pub fn encode_amqp1_attach(
    channel: u16,
    name: &str,
    handle: u32,
    role: Amqp1Role,
) -> Result<Vec<u8>, TransportError> {
    reject_text(name, "AMQP link name is empty", "AMQP link name is rejected")?;
    let mut elements = Vec::new();
    push_str(&mut elements, name)?;
    push_uint(&mut elements, handle);
    elements.push(match role {
        Amqp1Role::Sender => 0x42,
        Amqp1Role::Receiver => 0x41,
    });
    frame(channel, 0x12, 3, &elements)
}

/// Attach with source and target addresses after two null settle modes.
///
/// The list has seven fields: name, handle, role, snd-settle-mode `0x40`,
/// rcv-settle-mode `0x40`, source `0x28`, and target `0x29`. A non-empty
/// address is str8, or str32 `0xb1` when it does not fit in str8. An empty
/// address is null `0x40` inside that terminus.
/// Both termini are written. This function does not open a socket and does
/// not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP link name is empty` when `name` is empty,
/// `AMQP link name is rejected` when `name` contains a zero byte,
/// `AMQP attach address is rejected` when `source` or `target` contains a
/// zero byte, and `AMQP frame is too long` when the frame size or a list32
/// size does not fit in a `u32`. The error text does not include the name
/// or the address.
pub fn encode_amqp1_attach_addresses(
    channel: u16,
    name: &str,
    handle: u32,
    role: Amqp1Role,
    source: &str,
    target: &str,
) -> Result<Vec<u8>, TransportError> {
    reject_text(name, "AMQP link name is empty", "AMQP link name is rejected")?;
    if source.as_bytes().contains(&0) || target.as_bytes().contains(&0) {
        return Err(TransportError::new("AMQP attach address is rejected"));
    }
    let mut elements = Vec::new();
    push_str(&mut elements, name)?;
    push_uint(&mut elements, handle);
    elements.push(match role {
        Amqp1Role::Sender => 0x42,
        Amqp1Role::Receiver => 0x41,
    });
    elements.push(0x40);
    elements.push(0x40);
    push_terminus(&mut elements, 0x28, source)?;
    push_terminus(&mut elements, 0x29, target)?;
    frame(channel, 0x12, 7, &elements)
}

/// Attach with one unsettled map8 record after four null fields.
///
/// `None` returns the same bytes as [`encode_amqp1_attach`]. `Some` writes
/// eight fields: name, handle, role, four nulls `0x40`, and one map8 `0xc1`.
/// The record is one vbin8 key and a null value. Source and target termini
/// are not written. This function does not open a socket and does not call
/// lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP link name is empty` when `name` is empty,
/// `AMQP link name is rejected` when `name` contains a zero byte,
/// `AMQP unsettled tag is empty` when `tag` is `Some` and the slice is empty,
/// and `AMQP frame is too long` when the tag is longer than 251 bytes or the
/// frame size does not fit in a `u32`. The error text does not include the
/// name or the tag.
pub fn encode_amqp1_attach_unsettled(
    channel: u16,
    name: &str,
    handle: u32,
    role: Amqp1Role,
    tag: Option<&[u8]>,
) -> Result<Vec<u8>, TransportError> {
    reject_text(name, "AMQP link name is empty", "AMQP link name is rejected")?;
    let Some(tag) = tag else {
        return encode_amqp1_attach(channel, name, handle, role);
    };
    if tag.is_empty() {
        return Err(TransportError::new("AMQP unsettled tag is empty"));
    }
    if tag.len() > 251 {
        return Err(TransportError::new("AMQP frame is too long"));
    }
    let mut elements = Vec::new();
    push_str(&mut elements, name)?;
    push_uint(&mut elements, handle);
    elements.push(match role {
        Amqp1Role::Sender => 0x42,
        Amqp1Role::Receiver => 0x41,
    });
    elements.extend_from_slice(&[0x40, 0x40, 0x40, 0x40]);
    push_unsettled_record(&mut elements, tag)?;
    frame(channel, 0x12, 8, &elements)
}

/// Declare with one transaction name. The performative code is `0x31`.
///
/// This function does not open a socket and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP transaction name is empty` when `name` is empty,
/// `AMQP transaction name is rejected` when it contains a zero byte, and
/// `AMQP frame is too long` when the frame size or the list32 size does not
/// fit in a `u32`. The error text does not include the name.
pub fn encode_amqp1_declare(channel: u16, name: &str) -> Result<Vec<u8>, TransportError> {
    encode_transaction(channel, 0x31, name)
}

/// Discharge with one transaction name. The performative code is `0x32`.
///
/// This function does not open a socket and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP transaction name is empty` when `name` is empty,
/// `AMQP transaction name is rejected` when it contains a zero byte, and
/// `AMQP frame is too long` when the frame size or the list32 size does not
/// fit in a `u32`. The error text does not include the name.
pub fn encode_amqp1_discharge(channel: u16, name: &str) -> Result<Vec<u8>, TransportError> {
    encode_transaction(channel, 0x32, name)
}

fn encode_transaction(channel: u16, code: u8, name: &str) -> Result<Vec<u8>, TransportError> {
    reject_text(
        name,
        "AMQP transaction name is empty",
        "AMQP transaction name is rejected",
    )?;
    let mut elements = Vec::new();
    push_str(&mut elements, name)?;
    frame(channel, code, 1, &elements)
}

/// Flow. `next-incoming-id` is null and `next-outgoing-id` is 0.
///
/// Handle, delivery-count, link-credit, available, drain, echo, and properties
/// stay absent. This function does not open a socket.
///
/// # Errors
///
/// [`TransportError`] `AMQP frame is too long` when the frame size or the
/// list32 size does not fit in a `u32`.
pub fn encode_amqp1_flow(
    channel: u16,
    incoming_window: u32,
    outgoing_window: u32,
) -> Result<Vec<u8>, TransportError> {
    let mut elements = Vec::new();
    elements.push(0x40);
    push_uint(&mut elements, incoming_window);
    push_uint(&mut elements, 0);
    push_uint(&mut elements, outgoing_window);
    frame(channel, 0x13, 4, &elements)
}

/// Transfer with only the handle. No payload follows the performative.
///
/// This function does not open a socket.
///
/// # Errors
///
/// [`TransportError`] `AMQP frame is too long` when the frame size or the
/// list32 size does not fit in a `u32`.
pub fn encode_amqp1_transfer(channel: u16, handle: u32) -> Result<Vec<u8>, TransportError> {
    let mut elements = Vec::new();
    push_uint(&mut elements, handle);
    frame(channel, 0x14, 1, &elements)
}

/// Transfer plus one data section after the performative list.
///
/// An empty `body` returns the same bytes as [`encode_amqp1_transfer`] and
/// does not write `0x75`. A non-empty body keeps bytes from index 4 of that
/// frame, replaces the first four bytes with the new frame size, then writes
/// constructor `0x75`, a big-endian `u32` length, and the bytes. The body
/// stays outside the list and is not read as UTF-8 or JSON. This function
/// does not open a socket and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP frame is too long` when the body length or the
/// frame size does not fit in a `u32`. The error text does not include the
/// body.
pub fn encode_amqp1_transfer_data(
    channel: u16,
    handle: u32,
    body: &[u8],
) -> Result<Vec<u8>, TransportError> {
    let mut frame = encode_amqp1_transfer(channel, handle)?;
    if body.is_empty() {
        return Ok(frame);
    }
    let Some(added) = 5usize.checked_add(body.len()) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let Some(total) = frame.len().checked_add(added) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let Ok(size) = u32::try_from(total) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let Ok(body_len) = u32::try_from(body.len()) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    frame[..4].copy_from_slice(&size.to_be_bytes());
    frame.push(0x75);
    frame.extend_from_slice(&body_len.to_be_bytes());
    frame.extend_from_slice(body);
    Ok(frame)
}

/// Disposition with role and first. Last, settled, state, and batchable stay absent.
///
/// This function does not open a socket.
///
/// # Errors
///
/// [`TransportError`] `AMQP frame is too long` when the frame size or the
/// list32 size does not fit in a `u32`.
pub fn encode_amqp1_disposition(
    channel: u16,
    role: Amqp1Role,
    first: u32,
) -> Result<Vec<u8>, TransportError> {
    let mut elements = Vec::new();
    elements.push(match role {
        Amqp1Role::Sender => 0x42,
        Amqp1Role::Receiver => 0x41,
    });
    push_uint(&mut elements, first);
    frame(channel, 0x15, 2, &elements)
}

/// Detach with only the handle. Closed and error stay absent.
///
/// This function does not open a socket.
///
/// # Errors
///
/// [`TransportError`] `AMQP frame is too long` when the frame size or the
/// list32 size does not fit in a `u32`.
pub fn encode_amqp1_detach(channel: u16, handle: u32) -> Result<Vec<u8>, TransportError> {
    let mut elements = Vec::new();
    push_uint(&mut elements, handle);
    frame(channel, 0x16, 1, &elements)
}

/// End with no error. The list is empty list8, not the empty-list code `0x45`.
///
/// This function does not open a socket.
///
/// # Errors
///
/// [`TransportError`] `AMQP frame is too long` when the frame size or the
/// list32 size does not fit in a `u32`.
pub fn encode_amqp1_end(channel: u16) -> Result<Vec<u8>, TransportError> {
    frame(channel, 0x17, 0, &[])
}

/// Close with no error. The list is empty list8, not the empty-list code `0x45`.
///
/// This function does not open a socket.
///
/// # Errors
///
/// [`TransportError`] `AMQP frame is too long` when the frame size or the
/// list32 size does not fit in a `u32`.
pub fn encode_amqp1_close(channel: u16) -> Result<Vec<u8>, TransportError> {
    frame(channel, 0x18, 0, &[])
}

/// SASL protocol header `AMQP` 3 1 0 0. Protocol id 2 is not written.
///
/// [`encode_amqp1_header`] stays protocol id 0. This function does not open
/// a socket.
pub fn encode_amqp1_sasl_header() -> [u8; 8] {
    *b"AMQP\x03\x01\x00\x00"
}

/// SASL mechanisms with one symbol. The frame type is `0x01` and the channel is 0.
///
/// The performative code is `0x40`. A second mechanism and an array are not
/// written. This function does not open a socket and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP SASL mechanism is empty` when `mechanism` is
/// empty, `AMQP SASL mechanism is rejected` when it contains a zero byte or a
/// byte at or above `0x80`, and `AMQP frame is too long` when the frame size
/// or the list32 size does not fit in a `u32`. The error text does not include
/// the mechanism.
pub fn encode_amqp1_sasl_mechanisms(mechanism: &str) -> Result<Vec<u8>, TransportError> {
    encode_sasl_symbol(0x40, mechanism)
}

/// SASL init with one mechanism symbol. `initial-response` and `hostname` stay absent.
///
/// The performative code is `0x41`. The frame type is `0x01` and the channel
/// is 0. This function does not open a socket and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP SASL mechanism is empty` when `mechanism` is
/// empty, `AMQP SASL mechanism is rejected` when it contains a zero byte or a
/// byte at or above `0x80`, and `AMQP frame is too long` when the frame size
/// or the list32 size does not fit in a `u32`. The error text does not include
/// the mechanism.
pub fn encode_amqp1_sasl_init(mechanism: &str) -> Result<Vec<u8>, TransportError> {
    encode_sasl_symbol(0x41, mechanism)
}

/// SASL challenge. An empty slice is vbin8 `0xa0 0x00`.
///
/// The performative code is `0x42`. A value of 256 bytes is vbin32 `0xb0`.
/// The frame type is `0x01` and the channel is 0. This function does not open
/// a socket and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP frame is too long` when the frame size or the
/// list32 size does not fit in a `u32`. The error text does not include the
/// challenge.
pub fn encode_amqp1_sasl_challenge(challenge: &[u8]) -> Result<Vec<u8>, TransportError> {
    encode_sasl_binary(0x42, challenge)
}

/// SASL response. An empty slice is vbin8 `0xa0 0x00`.
///
/// The performative code is `0x43`. A value of 256 bytes is vbin32 `0xb0`.
/// The frame type is `0x01` and the channel is 0. This function does not open
/// a socket and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP frame is too long` when the frame size or the
/// list32 size does not fit in a `u32`. The error text does not include the
/// response.
pub fn encode_amqp1_sasl_response(response: &[u8]) -> Result<Vec<u8>, TransportError> {
    encode_sasl_binary(0x43, response)
}

/// SASL outcome with one ubyte code. `additional-data` stays absent.
///
/// The performative code is `0x44`. The codes are `0` ok, `1` auth, `2` sys,
/// `3` sys-perm, and `4` sys-temp. The code is ubyte `0x50`, not uint0
/// `0x43`. The frame type is `0x01` and the channel is 0. This function does
/// not open a socket and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP SASL outcome is empty` when `code` is absent,
/// `AMQP SASL outcome is rejected` when `code` is above 4, and `AMQP frame is
/// too long` when the frame size or the list32 size does not fit in a `u32`.
/// The error text does not include the code.
pub fn encode_amqp1_sasl_outcome(code: Option<u8>) -> Result<Vec<u8>, TransportError> {
    let Some(code) = code else {
        return Err(TransportError::new("AMQP SASL outcome is empty"));
    };
    if code > 4 {
        return Err(TransportError::new("AMQP SASL outcome is rejected"));
    }
    sasl_frame(0x44, 1, &[0x50, code])
}

fn reject_text(text: &str, empty: &str, nul: &str) -> Result<(), TransportError> {
    if text.is_empty() {
        return Err(TransportError::new(empty));
    }
    if text.as_bytes().contains(&0) {
        return Err(TransportError::new(nul));
    }
    Ok(())
}

fn push_str(out: &mut Vec<u8>, text: &str) -> Result<(), TransportError> {
    let bytes = text.as_bytes();
    if bytes.len() <= 255 {
        out.push(0xa1);
        out.push(bytes.len() as u8);
        out.extend_from_slice(bytes);
        return Ok(());
    }
    let Ok(len) = u32::try_from(bytes.len()) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    out.push(0xb1);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

fn push_terminus(out: &mut Vec<u8>, code: u8, address: &str) -> Result<(), TransportError> {
    let mut encoded = Vec::new();
    if address.is_empty() {
        encoded.push(0x40);
    } else {
        push_str(&mut encoded, address)?;
    }
    out.extend_from_slice(&[0x00, 0x53, code]);
    push_list(out, 1, &encoded)
}

/// One map8 record: a vbin8 key and a null value. Count is `2`.
fn push_unsettled_record(out: &mut Vec<u8>, tag: &[u8]) -> Result<(), TransportError> {
    let Some(map_size) = tag.len().checked_add(4) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let Ok(map_size) = u8::try_from(map_size) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let Ok(tag_len) = u8::try_from(tag.len()) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    out.push(0xc1);
    out.push(map_size);
    out.push(0x02);
    out.push(0xa0);
    out.push(tag_len);
    out.extend_from_slice(tag);
    out.push(0x40);
    Ok(())
}

fn push_uint(out: &mut Vec<u8>, value: u32) {
    match value {
        0 => out.push(0x43),
        1..=255 => {
            out.push(0x52);
            out.push(value as u8);
        }
        _ => {
            out.push(0x70);
            out.extend_from_slice(&value.to_be_bytes());
        }
    }
}

/// List8 counts the count byte and the elements. List32 counts the four
/// count bytes and the elements. `AMQP frame is too long` is returned when
/// the frame size or the list32 size does not fit in a `u32`.
fn frame(channel: u16, code: u8, count: u8, elements: &[u8]) -> Result<Vec<u8>, TransportError> {
    let narrow = match elements.len().checked_add(1) {
        Some(body) => u8::try_from(body).is_ok(),
        None => false,
    };
    let overhead = if narrow { 14 } else { 20 };
    let Some(frame_len) = elements.len().checked_add(overhead) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let Ok(size) = u32::try_from(frame_len) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    if !narrow {
        let Some(list_body) = elements.len().checked_add(4) else {
            return Err(TransportError::new("AMQP frame is too long"));
        };
        if u32::try_from(list_body).is_err() {
            return Err(TransportError::new("AMQP frame is too long"));
        }
    }
    let mut out = Vec::with_capacity(frame_len);
    out.extend_from_slice(&size.to_be_bytes());
    out.push(2);
    out.push(0);
    out.extend_from_slice(&channel.to_be_bytes());
    out.extend_from_slice(&[0x00, 0x53, code]);
    push_list(&mut out, count, elements)?;
    Ok(out)
}

fn push_list(out: &mut Vec<u8>, count: u8, elements: &[u8]) -> Result<(), TransportError> {
    if let Some(body) = elements.len().checked_add(1) {
        if let Ok(list_size) = u8::try_from(body) {
            out.push(0xc0);
            out.push(list_size);
            out.push(count);
            out.extend_from_slice(elements);
            return Ok(());
        }
    }
    let Some(body) = elements.len().checked_add(4) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let Ok(list_size) = u32::try_from(body) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    out.push(0xd0);
    out.extend_from_slice(&list_size.to_be_bytes());
    out.extend_from_slice(&u32::from(count).to_be_bytes());
    out.extend_from_slice(elements);
    Ok(())
}

fn reject_mechanism(name: &str) -> Result<(), TransportError> {
    if name.is_empty() {
        return Err(TransportError::new("AMQP SASL mechanism is empty"));
    }
    if name.bytes().any(|byte| byte == 0 || byte >= 0x80) {
        return Err(TransportError::new("AMQP SASL mechanism is rejected"));
    }
    Ok(())
}

fn encode_sasl_symbol(code: u8, mechanism: &str) -> Result<Vec<u8>, TransportError> {
    reject_mechanism(mechanism)?;
    let mut elements = Vec::new();
    push_symbol(&mut elements, mechanism)?;
    sasl_frame(code, 1, &elements)
}

fn encode_sasl_binary(code: u8, bytes: &[u8]) -> Result<Vec<u8>, TransportError> {
    let mut elements = Vec::new();
    push_binary(&mut elements, bytes)?;
    sasl_frame(code, 1, &elements)
}

/// One sym8 or sym32. An empty name and a non-ASCII byte are already rejected.
fn push_symbol(out: &mut Vec<u8>, text: &str) -> Result<(), TransportError> {
    let bytes = text.as_bytes();
    if bytes.len() <= 255 {
        out.push(0xa3);
        out.push(bytes.len() as u8);
        out.extend_from_slice(bytes);
        return Ok(());
    }
    let Ok(len) = u32::try_from(bytes.len()) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    out.push(0xb3);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

/// One vbin8 or vbin32. An empty slice is `0xa0 0x00`.
fn push_binary(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), TransportError> {
    if bytes.len() <= 255 {
        out.push(0xa0);
        out.push(bytes.len() as u8);
        out.extend_from_slice(bytes);
        return Ok(());
    }
    let Ok(len) = u32::try_from(bytes.len()) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    out.push(0xb0);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

/// SASL frame: doff 2, type `0x01`, channel 0. This does not call [`frame`].
fn sasl_frame(code: u8, count: u8, elements: &[u8]) -> Result<Vec<u8>, TransportError> {
    let narrow = match elements.len().checked_add(1) {
        Some(body) => u8::try_from(body).is_ok(),
        None => false,
    };
    let overhead = if narrow { 14 } else { 20 };
    let Some(frame_len) = elements.len().checked_add(overhead) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let Ok(size) = u32::try_from(frame_len) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    if !narrow {
        let Some(list_body) = elements.len().checked_add(4) else {
            return Err(TransportError::new("AMQP frame is too long"));
        };
        if u32::try_from(list_body).is_err() {
            return Err(TransportError::new("AMQP frame is too long"));
        }
    }
    let mut out = Vec::with_capacity(frame_len);
    out.extend_from_slice(&size.to_be_bytes());
    out.push(2);
    out.push(1);
    out.extend_from_slice(&[0x00, 0x00]);
    out.extend_from_slice(&[0x00, 0x53, code]);
    push_list(&mut out, count, elements)?;
    Ok(out)
}

fn role_code(role: Amqp1Role) -> u8 {
    match role {
        Amqp1Role::Sender => 0x42,
        Amqp1Role::Receiver => 0x41,
    }
}

fn push_durability(out: &mut Vec<u8>, durable: u8) -> Result<(), TransportError> {
    match durable {
        0 => out.push(0x43),
        1 => out.extend_from_slice(&[0x52, 0x01]),
        2 => out.extend_from_slice(&[0x52, 0x02]),
        _ => return Err(TransportError::new("AMQP attach durability is rejected")),
    }
    Ok(())
}

fn push_terminus_durable(
    out: &mut Vec<u8>,
    code: u8,
    address: &str,
    durable: u8,
) -> Result<(), TransportError> {
    let mut encoded = Vec::new();
    if address.is_empty() {
        encoded.push(0x40);
    } else {
        push_str(&mut encoded, address)?;
    }
    push_durability(&mut encoded, durable)?;
    out.extend_from_slice(&[0x00, 0x53, code]);
    push_list(out, 2, &encoded)
}

/// Attach whose source and target each carry an address and `durable`.
///
/// The terminus list count is 2. `0` is uint0 `0x43`, `1` is smalluint
/// `0x52 0x01`, and `2` is `0x52 0x02`. The same value is written in both
/// termini. An empty address stays null `0x40` and is followed by `durable`.
/// [`encode_amqp1_attach_addresses`] stays count 1. This function does not
/// open a socket and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP link name is empty` when `name` is empty,
/// `AMQP link name is rejected` when `name` contains a zero byte,
/// `AMQP attach address is rejected` when an address contains a zero byte,
/// `AMQP attach durability is rejected` when `durable` is above 2, and
/// `AMQP frame is too long` when the frame does not fit. The error text does
/// not include the name, the address, or the rejected value.
pub fn encode_amqp1_attach_durable(
    channel: u16,
    name: &str,
    handle: u32,
    role: Amqp1Role,
    source: &str,
    target: &str,
    durable: u8,
) -> Result<Vec<u8>, TransportError> {
    reject_text(name, "AMQP link name is empty", "AMQP link name is rejected")?;
    if source.as_bytes().contains(&0) || target.as_bytes().contains(&0) {
        return Err(TransportError::new("AMQP attach address is rejected"));
    }
    if durable > 2 {
        return Err(TransportError::new("AMQP attach durability is rejected"));
    }
    let mut elements = Vec::new();
    push_str(&mut elements, name)?;
    push_uint(&mut elements, handle);
    elements.push(role_code(role));
    elements.push(0x40);
    elements.push(0x40);
    push_terminus_durable(&mut elements, 0x28, source, durable)?;
    push_terminus_durable(&mut elements, 0x29, target, durable)?;
    frame(channel, 0x12, 7, &elements)
}

fn push_vbin8_null(out: &mut Vec<u8>, tag: &[u8]) -> Result<(), TransportError> {
    let Ok(tag_len) = u8::try_from(tag.len()) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    out.push(0xa0);
    out.push(tag_len);
    out.extend_from_slice(tag);
    out.push(0x40);
    Ok(())
}

/// Attach with one map8 of two unsettled records.
///
/// Count is `4`. Each record is a vbin8 key and a null `0x40`. A map that
/// does not fit in map8 is `AMQP frame is too long`; map32 is not written.
/// [`encode_amqp1_attach_unsettled`] stays one record. This function does not
/// open a socket and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP link name is empty`, `AMQP link name is rejected`,
/// `AMQP unsettled tag is empty` when either tag is empty,
/// `AMQP unsettled tag is rejected` when the tags are equal, and
/// `AMQP frame is too long` when the map does not fit in map8. The error text
/// does not include the name or the tag.
pub fn encode_amqp1_attach_unsettled_pair(
    channel: u16,
    name: &str,
    handle: u32,
    role: Amqp1Role,
    first: &[u8],
    second: &[u8],
) -> Result<Vec<u8>, TransportError> {
    reject_text(name, "AMQP link name is empty", "AMQP link name is rejected")?;
    if first.is_empty() || second.is_empty() {
        return Err(TransportError::new("AMQP unsettled tag is empty"));
    }
    if first == second {
        return Err(TransportError::new("AMQP unsettled tag is rejected"));
    }
    let Some(body) = first.len().checked_add(second.len()) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let Some(map_size) = body.checked_add(7) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let Ok(map_size) = u8::try_from(map_size) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let mut map = Vec::new();
    map.push(0xc1);
    map.push(map_size);
    map.push(0x04);
    push_vbin8_null(&mut map, first)?;
    push_vbin8_null(&mut map, second)?;
    let mut elements = Vec::new();
    push_str(&mut elements, name)?;
    push_uint(&mut elements, handle);
    elements.push(role_code(role));
    elements.extend_from_slice(&[0x40, 0x40, 0x40, 0x40]);
    elements.extend_from_slice(&map);
    frame(channel, 0x12, 8, &elements)
}

/// Disposition with role, first, null last, null settled, and accepted.
///
/// Accepted is the described type `0x00 0x53 0x24` and an empty list8
/// `c0 01 00`, not the code `0x45`. [`encode_amqp1_disposition`] stays two
/// fields. This function does not open a socket and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP frame is too long` when the frame does not fit.
pub fn encode_amqp1_disposition_accepted(
    channel: u16,
    role: Amqp1Role,
    first: u32,
) -> Result<Vec<u8>, TransportError> {
    let mut elements = Vec::new();
    elements.push(role_code(role));
    push_uint(&mut elements, first);
    elements.push(0x40);
    elements.push(0x40);
    elements.extend_from_slice(&[0x00, 0x53, 0x24]);
    push_list(&mut elements, 0, &[])?;
    frame(channel, 0x15, 5, &elements)
}

/// Attach with one unsettled map32 record whose tag does not fit in map8.
///
/// Lengths `252..=255` are vbin8 inside map32. The map32 size counts the four
/// count bytes and the body. Lengths `1..=251` stay on
/// [`encode_amqp1_attach_unsettled`]. This function does not write a vbin32
/// key, does not open a socket, and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP link name is empty`, `AMQP link name is rejected`,
/// `AMQP unsettled tag is empty` when `tag` is empty,
/// `AMQP unsettled map is rejected` when the length is `1..=251`, and
/// `AMQP frame is too long` when the length is at least 256 or the frame does
/// not fit. The error text does not include the name or the tag.
pub fn encode_amqp1_attach_unsettled_map32(
    channel: u16,
    name: &str,
    handle: u32,
    role: Amqp1Role,
    tag: &[u8],
) -> Result<Vec<u8>, TransportError> {
    reject_text(name, "AMQP link name is empty", "AMQP link name is rejected")?;
    if tag.is_empty() {
        return Err(TransportError::new("AMQP unsettled tag is empty"));
    }
    if (1..=251).contains(&tag.len()) {
        return Err(TransportError::new("AMQP unsettled map is rejected"));
    }
    if tag.len() >= 256 {
        return Err(TransportError::new("AMQP frame is too long"));
    }
    let Ok(tag_len) = u8::try_from(tag.len()) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let Some(map_size) = tag.len().checked_add(7) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let Ok(map_size) = u32::try_from(map_size) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let mut map = Vec::new();
    map.push(0xd1);
    map.extend_from_slice(&map_size.to_be_bytes());
    map.extend_from_slice(&2u32.to_be_bytes());
    map.push(0xa0);
    map.push(tag_len);
    map.extend_from_slice(tag);
    map.push(0x40);
    let mut elements = Vec::new();
    push_str(&mut elements, name)?;
    push_uint(&mut elements, handle);
    elements.push(role_code(role));
    elements.extend_from_slice(&[0x40, 0x40, 0x40, 0x40]);
    elements.extend_from_slice(&map);
    frame(channel, 0x12, 8, &elements)
}

/// Attach whose target is the local-transaction coordinator.
///
/// Source is null `0x40`. The target is the described type `0x00 0x53 0x30`
/// with one sym8 `amqp:local-transactions`. [`encode_amqp1_attach_addresses`]
/// stays target `0x29`. This function does not open a socket and does not
/// call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP link name is empty`, `AMQP link name is rejected`,
/// and `AMQP frame is too long`. The error text does not include the name.
pub fn encode_amqp1_attach_coordinator(
    channel: u16,
    name: &str,
    handle: u32,
    role: Amqp1Role,
) -> Result<Vec<u8>, TransportError> {
    reject_text(name, "AMQP link name is empty", "AMQP link name is rejected")?;
    let mut capability = Vec::new();
    push_symbol(&mut capability, "amqp:local-transactions")?;
    let mut elements = Vec::new();
    push_str(&mut elements, name)?;
    push_uint(&mut elements, handle);
    elements.push(role_code(role));
    elements.extend_from_slice(&[0x40, 0x40, 0x40]);
    elements.extend_from_slice(&[0x00, 0x53, 0x30]);
    push_list(&mut elements, 1, &capability)?;
    frame(channel, 0x12, 7, &elements)
}

fn checked_short_binary(bytes: &[u8], empty: &str, rejected: &str) -> Result<(), TransportError> {
    if bytes.is_empty() {
        return Err(TransportError::new(empty));
    }
    if bytes.len() > 32 {
        return Err(TransportError::new(rejected));
    }
    Ok(())
}

/// Disposition whose state is declared and one vbin8 txn-id.
///
/// The described type is `0x00 0x53 0x33`. The performative stays `0x15`.
/// The id length is `1..=32`. This function does not write `0xa1` or `0xb0`,
/// does not open a socket, and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP transaction id is empty` when `txn_id` is empty,
/// `AMQP transaction id is rejected` when it is longer than 32 bytes, and
/// `AMQP frame is too long` when the frame does not fit. The error text does
/// not include the id.
pub fn encode_amqp1_disposition_declared(
    channel: u16,
    role: Amqp1Role,
    first: u32,
    txn_id: &[u8],
) -> Result<Vec<u8>, TransportError> {
    checked_short_binary(
        txn_id,
        "AMQP transaction id is empty",
        "AMQP transaction id is rejected",
    )?;
    let mut state = Vec::new();
    push_binary(&mut state, txn_id)?;
    let mut elements = Vec::new();
    elements.push(role_code(role));
    push_uint(&mut elements, first);
    elements.push(0x40);
    elements.push(0x40);
    elements.extend_from_slice(&[0x00, 0x53, 0x33]);
    push_list(&mut elements, 1, &state)?;
    frame(channel, 0x15, 5, &elements)
}

/// Declare whose one field is a vbin8 global id, not a string.
///
/// [`encode_amqp1_declare`] stays a string. The id length is `1..=32`.
/// This function does not open a socket and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP global id is empty` when `global_id` is empty,
/// `AMQP global id is rejected` when it is longer than 32 bytes, and
/// `AMQP frame is too long` when the frame does not fit. The error text does
/// not include the id.
pub fn encode_amqp1_declare_global_id(
    channel: u16,
    global_id: &[u8],
) -> Result<Vec<u8>, TransportError> {
    checked_short_binary(
        global_id,
        "AMQP global id is empty",
        "AMQP global id is rejected",
    )?;
    let mut elements = Vec::new();
    push_binary(&mut elements, global_id)?;
    frame(channel, 0x31, 1, &elements)
}

/// Discharge with the transaction name and a fail boolean.
///
/// `false` is `0x42` and `true` is `0x41`. [`encode_amqp1_discharge`] stays
/// one string and does not gain `false`. This function does not write a
/// binary txn-id, does not open a socket, and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP transaction name is empty`, `AMQP transaction name
/// is rejected`, and `AMQP frame is too long`. The error text does not include
/// the name.
pub fn encode_amqp1_discharge_fail(
    channel: u16,
    name: &str,
    fail: bool,
) -> Result<Vec<u8>, TransportError> {
    reject_text(
        name,
        "AMQP transaction name is empty",
        "AMQP transaction name is rejected",
    )?;
    let mut elements = Vec::new();
    push_str(&mut elements, name)?;
    elements.push(if fail { 0x41 } else { 0x42 });
    frame(channel, 0x32, 2, &elements)
}

/// Discharge whose one field is a vbin8 txn-id and not a fail flag.
///
/// [`encode_amqp1_discharge`] stays a string `0xa1`. The id length is
/// `1..=32`. This function does not write `0xb0`, does not open a socket, and
/// does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP transaction id is empty`, `AMQP transaction id is
/// rejected` when the id is longer than 32 bytes, and `AMQP frame is too
/// long`. The error text does not include the id.
pub fn encode_amqp1_discharge_txn_id(channel: u16, txn_id: &[u8]) -> Result<Vec<u8>, TransportError> {
    checked_short_binary(
        txn_id,
        "AMQP transaction id is empty",
        "AMQP transaction id is rejected",
    )?;
    let mut elements = Vec::new();
    push_binary(&mut elements, txn_id)?;
    frame(channel, 0x32, 1, &elements)
}

fn append_to_frame(frame: &mut Vec<u8>, extra: &[u8]) -> Result<(), TransportError> {
    let Some(total) = frame.len().checked_add(extra.len()) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let Ok(size) = u32::try_from(total) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    frame[..4].copy_from_slice(&size.to_be_bytes());
    frame.extend_from_slice(extra);
    Ok(())
}

/// Transfer plus one described data section `0x00 0x53 0x75`.
///
/// An empty body returns the same bytes as [`encode_amqp1_transfer`]. A body
/// of `1..=255` bytes is vbin8 `0xa0`. A longer body is vbin32 `0xb0`.
/// [`encode_amqp1_transfer_data`] stays the bare constructor `0x75` and a
/// uint32 length. This function does not open a socket and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP frame is too long` when the body or the frame does
/// not fit in a `u32`. The error text does not include the body.
pub fn encode_amqp1_transfer_described_data(
    channel: u16,
    handle: u32,
    body: &[u8],
) -> Result<Vec<u8>, TransportError> {
    let mut frame = encode_amqp1_transfer(channel, handle)?;
    if body.is_empty() {
        return Ok(frame);
    }
    let mut section = vec![0x00, 0x53, 0x75];
    push_binary(&mut section, body)?;
    append_to_frame(&mut frame, &section)?;
    Ok(frame)
}

fn push_bare_data(out: &mut Vec<u8>, body: &[u8]) -> Result<(), TransportError> {
    let Ok(len) = u32::try_from(body.len()) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    out.push(0x75);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(body);
    Ok(())
}

/// Transfer plus exactly two bare data sections.
///
/// Each section is constructor `0x75` and a uint32 length. The described type
/// `0x00 0x53 0x75` is not written. [`encode_amqp1_transfer_data`] of an empty
/// body still writes no section. This function does not open a socket and does
/// not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP data section is empty` when either body is empty,
/// and `AMQP frame is too long` when a length or the frame does not fit. The
/// error text does not include the body.
pub fn encode_amqp1_transfer_two_data(
    channel: u16,
    handle: u32,
    first: &[u8],
    second: &[u8],
) -> Result<Vec<u8>, TransportError> {
    if first.is_empty() || second.is_empty() {
        return Err(TransportError::new("AMQP data section is empty"));
    }
    let mut frame = encode_amqp1_transfer(channel, handle)?;
    let mut extra = Vec::new();
    push_bare_data(&mut extra, first)?;
    push_bare_data(&mut extra, second)?;
    append_to_frame(&mut frame, &extra)?;
    Ok(frame)
}

/// SASL init with a mechanism and one initial-response.
///
/// The list count is 2. Hostname is not written. An empty response is
/// `0xa0 0x00`. A value of 256 bytes is vbin32 `0xb0`.
/// [`encode_amqp1_sasl_init`] stays one symbol. This function does not open a
/// socket and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP SASL mechanism is empty`, `AMQP SASL mechanism is
/// rejected`, and `AMQP frame is too long`. The error text does not include
/// the mechanism or the response.
pub fn encode_amqp1_sasl_init_response(
    mechanism: &str,
    response: &[u8],
) -> Result<Vec<u8>, TransportError> {
    reject_mechanism(mechanism)?;
    let mut elements = Vec::new();
    push_symbol(&mut elements, mechanism)?;
    push_binary(&mut elements, response)?;
    sasl_frame(0x41, 2, &elements)
}

/// SASL init with a mechanism, null initial-response, and a hostname string.
///
/// The list count is 3. The null is `0x40`, not an empty vbin8. A byte above
/// `0x7F` is allowed in the hostname. This function does not write an
/// initial-response, does not open a socket, and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP SASL mechanism is empty`, `AMQP SASL mechanism is
/// rejected`, `AMQP SASL hostname is empty`, `AMQP SASL hostname is rejected`
/// when the hostname contains a zero byte, and `AMQP frame is too long`. The
/// error text does not include the mechanism or the hostname.
pub fn encode_amqp1_sasl_init_hostname(
    mechanism: &str,
    hostname: &str,
) -> Result<Vec<u8>, TransportError> {
    reject_mechanism(mechanism)?;
    if hostname.is_empty() {
        return Err(TransportError::new("AMQP SASL hostname is empty"));
    }
    if hostname.as_bytes().contains(&0) {
        return Err(TransportError::new("AMQP SASL hostname is rejected"));
    }
    let mut elements = Vec::new();
    push_symbol(&mut elements, mechanism)?;
    elements.push(0x40);
    push_str(&mut elements, hostname)?;
    sasl_frame(0x41, 3, &elements)
}

/// SASL outcome code 0 plus additional-data.
///
/// Codes `1..=4` are rejected here. [`encode_amqp1_sasl_outcome`] still writes
/// `0..=4` without this field. This function does not open a socket and does
/// not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP SASL additional-data is rejected` when `code` is
/// `1..=4`, `AMQP SASL outcome is rejected` when `code` is above 4, and
/// `AMQP frame is too long`. The error text does not include the code or the
/// data.
pub fn encode_amqp1_sasl_outcome_data(code: u8, data: &[u8]) -> Result<Vec<u8>, TransportError> {
    if code == 0 {
        let mut elements = vec![0x50, 0x00];
        push_binary(&mut elements, data)?;
        return sasl_frame(0x44, 2, &elements);
    }
    if (1..=4).contains(&code) {
        return Err(TransportError::new("AMQP SASL additional-data is rejected"));
    }
    Err(TransportError::new("AMQP SASL outcome is rejected"))
}

/// SASL mechanisms as one array8 of two different sym8 names.
///
/// The element constructor `0xa3` is written once. [`encode_amqp1_sasl_mechanisms`]
/// stays one symbol and does not write `0xe0`. This function does not open a
/// socket and does not call lapin.
///
/// # Errors
///
/// [`TransportError`] `AMQP SASL mechanism is empty` when either name is empty,
/// `AMQP SASL mechanism is rejected` when a name has a zero byte, a byte at or
/// above `0x80`, or the two names are equal, and `AMQP frame is too long` when
/// the array does not fit in array8. The error text does not include the name.
pub fn encode_amqp1_sasl_mechanisms_pair(
    first: &str,
    second: &str,
) -> Result<Vec<u8>, TransportError> {
    reject_mechanism(first)?;
    reject_mechanism(second)?;
    if first == second {
        return Err(TransportError::new("AMQP SASL mechanism is rejected"));
    }
    let left = first.as_bytes();
    let right = second.as_bytes();
    let Some(body) = left.len().checked_add(right.len()) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let Some(array_size) = body.checked_add(4) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let Ok(array_size) = u8::try_from(array_size) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let Ok(left_len) = u8::try_from(left.len()) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let Ok(right_len) = u8::try_from(right.len()) else {
        return Err(TransportError::new("AMQP frame is too long"));
    };
    let mut array = Vec::new();
    array.push(0xe0);
    array.push(array_size);
    array.push(0x02);
    array.push(0xa3);
    array.push(left_len);
    array.extend_from_slice(left);
    array.push(right_len);
    array.extend_from_slice(right);
    sasl_frame(0x40, 1, &array)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn amqp1_header_open_begin_and_attach_match_the_vectors() {
        assert_eq!(
            encode_amqp1_header(),
            [0x41, 0x4d, 0x51, 0x50, 0x00, 0x01, 0x00, 0x00]
        );
        assert_eq!(
            encode_amqp1_open("rpc").unwrap(),
            [
                0x00, 0x00, 0x00, 0x13, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x10, 0xc0, 0x06, 0x01,
                0xa1, 0x03, 0x72, 0x70, 0x63,
            ]
        );
        let begin = encode_amqp1_begin(0, 1, 1).unwrap();
        assert_eq!(
            begin,
            [
                0x00, 0x00, 0x00, 0x14, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x11, 0xc0, 0x07, 0x04,
                0x40, 0x43, 0x52, 0x01, 0x52, 0x01,
            ]
        );
        let mut on_channel_one = begin;
        on_channel_one[6] = 0x00;
        on_channel_one[7] = 0x01;
        assert_eq!(encode_amqp1_begin(1, 1, 1).unwrap(), on_channel_one);
        assert_eq!(
            encode_amqp1_attach(0, "rpc", 0, Amqp1Role::Sender).unwrap(),
            [
                0x00, 0x00, 0x00, 0x15, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xc0, 0x08, 0x03,
                0xa1, 0x03, 0x72, 0x70, 0x63, 0x43, 0x42,
            ]
        );
        let receiver = encode_amqp1_attach(0, "rpc", 0, Amqp1Role::Receiver).unwrap();
        assert_eq!(receiver[receiver.len() - 2..], [0x43, 0x41]);
    }

    #[test]
    fn amqp1_flow_transfer_disposition_detach_end_and_close_match_the_vectors() {
        let flow = encode_amqp1_flow(0, 1, 1).unwrap();
        assert_eq!(
            flow,
            [
                0x00, 0x00, 0x00, 0x14, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x13, 0xc0, 0x07, 0x04,
                0x40, 0x52, 0x01, 0x43, 0x52, 0x01,
            ]
        );
        let mut on_channel_one = flow;
        on_channel_one[6] = 0x00;
        on_channel_one[7] = 0x01;
        assert_eq!(encode_amqp1_flow(1, 1, 1).unwrap(), on_channel_one);
        assert_eq!(
            encode_amqp1_transfer(0, 0).unwrap(),
            [
                0x00, 0x00, 0x00, 0x0f, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x14, 0xc0, 0x02, 0x01,
                0x43,
            ]
        );
        assert_eq!(
            encode_amqp1_disposition(0, Amqp1Role::Sender, 0).unwrap(),
            [
                0x00, 0x00, 0x00, 0x10, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x15, 0xc0, 0x03, 0x02,
                0x42, 0x43,
            ]
        );
        let receiver = encode_amqp1_disposition(0, Amqp1Role::Receiver, 0).unwrap();
        assert_eq!(receiver[receiver.len() - 2..], [0x41, 0x43]);
        assert_eq!(
            encode_amqp1_disposition(0, Amqp1Role::Sender, 256).unwrap(),
            [
                0x00, 0x00, 0x00, 0x14, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x15, 0xc0, 0x07, 0x02,
                0x42, 0x70, 0x00, 0x00, 0x01, 0x00,
            ]
        );
        assert_eq!(
            encode_amqp1_detach(0, 0).unwrap(),
            [
                0x00, 0x00, 0x00, 0x0f, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x16, 0xc0, 0x02, 0x01,
                0x43,
            ]
        );
        assert_eq!(
            encode_amqp1_end(0).unwrap(),
            [
                0x00, 0x00, 0x00, 0x0e, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x17, 0xc0, 0x01, 0x00,
            ]
        );
        assert_eq!(
            encode_amqp1_close(0).unwrap(),
            [
                0x00, 0x00, 0x00, 0x0e, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x18, 0xc0, 0x01, 0x00,
            ]
        );
    }

    #[test]
    fn amqp1_transfer_data_frame_matches_the_vectors() {
        let bare = encode_amqp1_transfer(0, 0).unwrap();
        assert_eq!(encode_amqp1_transfer_data(0, 0, b"").unwrap(), bare);
        assert_eq!(
            encode_amqp1_transfer_data(1, 1, b"").unwrap(),
            encode_amqp1_transfer(1, 1).unwrap()
        );
        let body = encode_amqp1_transfer_data(0, 0, b"{}").unwrap();
        let golden = [
            0x00, 0x00, 0x00, 0x16, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x14, 0xc0, 0x02, 0x01, 0x43,
            0x75, 0x00, 0x00, 0x00, 0x02, 0x7b, 0x7d,
        ];
        assert_eq!(body, golden);
        assert_eq!(&body[4..bare.len()], &bare[4..]);
        assert_eq!(body.len(), bare.len() + 7);
        let mut on_channel_one = golden;
        on_channel_one[6] = 0x00;
        on_channel_one[7] = 0x01;
        assert_eq!(encode_amqp1_transfer_data(1, 0, b"{}").unwrap(), on_channel_one);
        assert_eq!(
            encode_amqp1_transfer_data(0, 1, b"{}").unwrap(),
            [
                0x00, 0x00, 0x00, 0x17, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x14, 0xc0, 0x03, 0x01,
                0x52, 0x01, 0x75, 0x00, 0x00, 0x00, 0x02, 0x7b, 0x7d,
            ]
        );
        assert_eq!(
            encode_amqp1_transfer_data(0, 0, &[0x00]).unwrap(),
            [
                0x00, 0x00, 0x00, 0x15, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x14, 0xc0, 0x02, 0x01,
                0x43, 0x75, 0x00, 0x00, 0x00, 0x01, 0x00,
            ]
        );
        let wide = encode_amqp1_transfer_data(0, 256, b"{}").unwrap();
        let wide_bare = encode_amqp1_transfer(0, 256).unwrap();
        assert_eq!(&wide[4..wide_bare.len()], &wide_bare[4..]);
        assert_eq!(
            &wide[wide_bare.len() - 5..wide_bare.len()],
            &[0x70, 0x00, 0x00, 0x01, 0x00]
        );
        assert_eq!(&wide[wide_bare.len()..], &[0x75, 0x00, 0x00, 0x00, 0x02, 0x7b, 0x7d]);
    }

    #[test]
    fn amqp1_uint_zero_and_wide_values_use_the_named_forms() {
        let zero = encode_amqp1_begin(0, 0, 0).unwrap();
        assert_eq!(&zero[zero.len() - 4..], &[0x40, 0x43, 0x43, 0x43]);
        let wide = encode_amqp1_begin(0, 256, 1).unwrap();
        assert_eq!(
            &wide[wide.len() - 9..],
            &[0x40, 0x43, 0x70, 0x00, 0x00, 0x01, 0x00, 0x52, 0x01]
        );
    }

    #[test]
    fn amqp1_ids_and_overlong_frames_are_rejected() {
        assert_eq!(
            encode_amqp1_open("").unwrap_err().to_string(),
            "AMQP container id is empty"
        );
        let nul = encode_amqp1_open("secret\0").unwrap_err();
        assert_eq!(nul.to_string(), "AMQP container id is rejected");
        assert!(!nul.to_string().contains("secret"));
        assert_eq!(
            encode_amqp1_attach(0, "", 0, Amqp1Role::Sender)
                .unwrap_err()
                .to_string(),
            "AMQP link name is empty"
        );
        let name = encode_amqp1_attach(0, "a\0b", 0, Amqp1Role::Receiver).unwrap_err();
        assert_eq!(name.to_string(), "AMQP link name is rejected");
        assert!(!name.to_string().contains('\0'));
        let long_nul = format!("{}{}{}", "z".repeat(200), '\0', "q".repeat(55));
        let wide_nul = encode_amqp1_open(&long_nul).unwrap_err();
        assert_eq!(wide_nul.to_string(), "AMQP container id is rejected");
        assert!(!wide_nul.to_string().contains('\0'));
        assert!(!wide_nul.to_string().contains('z'));
        assert!(!wide_nul.to_string().contains('q'));
        let link_nul = encode_amqp1_attach(0, &long_nul, 0, Amqp1Role::Sender).unwrap_err();
        assert_eq!(link_nul.to_string(), "AMQP link name is rejected");
        assert!(!link_nul.to_string().contains('\0'));
        assert!(!link_nul.to_string().contains('z'));
        assert!(!link_nul.to_string().contains('q'));
    }

    #[test]
    fn amqp1_wide_string_and_list_match_the_vectors() {
        let open_252 = encode_amqp1_open(&"a".repeat(252)).unwrap();
        assert_span(
            &open_252,
            &[
                0x00, 0x00, 0x01, 0x0c, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x10, 0xc0, 0xff, 0x01,
                0xa1, 0xfc,
            ],
            0x61,
            252,
            &[],
        );
        assert_eq!(open_252.len(), 268);
        let open_253 = encode_amqp1_open(&"b".repeat(253)).unwrap();
        assert_span(
            &open_253,
            &[
                0x00, 0x00, 0x01, 0x13, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x10, 0xd0, 0x00, 0x00,
                0x01, 0x03, 0x00, 0x00, 0x00, 0x01, 0xa1, 0xfd,
            ],
            0x62,
            253,
            &[],
        );
        assert_eq!(open_253.len(), 275);
        let open_255 = encode_amqp1_open(&"a".repeat(255)).unwrap();
        assert_span(
            &open_255,
            &[
                0x00, 0x00, 0x01, 0x15, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x10, 0xd0, 0x00, 0x00,
                0x01, 0x05, 0x00, 0x00, 0x00, 0x01, 0xa1, 0xff,
            ],
            0x61,
            255,
            &[],
        );
        assert_eq!(open_255.len(), 277);
        let open_256 = encode_amqp1_open(&"a".repeat(256)).unwrap();
        let wide_prefix = [
            0x00, 0x00, 0x01, 0x19, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x10, 0xd0, 0x00, 0x00, 0x01,
            0x09, 0x00, 0x00, 0x00, 0x01, 0xb1, 0x00, 0x00, 0x01, 0x00,
        ];
        assert_span(&open_256, &wide_prefix, 0x61, 256, &[]);
        assert_eq!(open_256.len(), 281);
        assert!(!open_256.contains(&0xb0));
        let accented = "é".repeat(128);
        assert_eq!(accented.len(), 256);
        let open_accented = encode_amqp1_open(&accented).unwrap();
        assert_eq!(&open_accented[..wide_prefix.len()], &wide_prefix);
        assert_eq!(open_accented.len(), 281);
        assert_eq!(&open_accented[wide_prefix.len()..], "é".repeat(128).as_bytes());
        let named = encode_amqp1_attach(0, &"a".repeat(256), 0, Amqp1Role::Sender).unwrap();
        assert_span(
            &named,
            &[
                0x00, 0x00, 0x01, 0x1b, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xd0, 0x00, 0x00,
                0x01, 0x0b, 0x00, 0x00, 0x00, 0x03, 0xb1, 0x00, 0x00, 0x01, 0x00,
            ],
            0x61,
            256,
            &[0x43, 0x42],
        );
        assert_eq!(named.len(), 283);
        let source_253 =
            encode_amqp1_attach_addresses(0, "rpc", 0, Amqp1Role::Sender, &"q".repeat(253), "dst")
                .unwrap();
        assert_span(
            &source_253,
            &[
                0x00, 0x00, 0x01, 0x33, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xd0, 0x00, 0x00,
                0x01, 0x23, 0x00, 0x00, 0x00, 0x07, 0xa1, 0x03, 0x72, 0x70, 0x63, 0x43, 0x42, 0x40,
                0x40, 0x00, 0x53, 0x28, 0xd0, 0x00, 0x00, 0x01, 0x03, 0x00, 0x00, 0x00, 0x01, 0xa1,
                0xfd,
            ],
            0x71,
            253,
            &[
                0x00, 0x53, 0x29, 0xc0, 0x06, 0x01, 0xa1, 0x03, 0x64, 0x73, 0x74,
            ],
        );
        assert_eq!(source_253.len(), 307);
        let source_256 =
            encode_amqp1_attach_addresses(0, "rpc", 0, Amqp1Role::Sender, &"q".repeat(256), "dst")
                .unwrap();
        assert_span(
            &source_256,
            &[
                0x00, 0x00, 0x01, 0x39, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xd0, 0x00, 0x00,
                0x01, 0x29, 0x00, 0x00, 0x00, 0x07, 0xa1, 0x03, 0x72, 0x70, 0x63, 0x43, 0x42, 0x40,
                0x40, 0x00, 0x53, 0x28, 0xd0, 0x00, 0x00, 0x01, 0x09, 0x00, 0x00, 0x00, 0x01, 0xb1,
                0x00, 0x00, 0x01, 0x00,
            ],
            0x71,
            256,
            &[
                0x00, 0x53, 0x29, 0xc0, 0x06, 0x01, 0xa1, 0x03, 0x64, 0x73, 0x74,
            ],
        );
        assert_eq!(source_256.len(), 313);
        let pair = encode_amqp1_attach_addresses(
            0,
            "rpc",
            0,
            Amqp1Role::Sender,
            &"n".repeat(120),
            &"m".repeat(120),
        )
        .unwrap();
        let pair_prefix = [
            0x00, 0x00, 0x01, 0x1d, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xd0, 0x00, 0x00, 0x01,
            0x0d, 0x00, 0x00, 0x00, 0x07, 0xa1, 0x03, 0x72, 0x70, 0x63, 0x43, 0x42, 0x40, 0x40, 0x00,
            0x53, 0x28, 0xc0, 0x7b, 0x01, 0xa1, 0x78,
        ];
        let pair_middle = [
            0x00, 0x53, 0x29, 0xc0, 0x7b, 0x01, 0xa1, 0x78,
        ];
        assert_eq!(pair.len(), 285);
        assert_eq!(&pair[..pair_prefix.len()], &pair_prefix);
        assert!(pair[pair_prefix.len()..pair_prefix.len() + 120]
            .iter()
            .all(|byte| *byte == 0x6e));
        let rest = pair_prefix.len() + 120;
        assert_eq!(&pair[rest..rest + pair_middle.len()], &pair_middle);
        assert!(pair[rest + pair_middle.len()..]
            .iter()
            .all(|byte| *byte == 0x6d));
        let mut on_channel_one = pair.clone();
        on_channel_one[6] = 0x00;
        on_channel_one[7] = 0x01;
        assert_eq!(
            encode_amqp1_attach_addresses(
                1,
                "rpc",
                0,
                Amqp1Role::Sender,
                &"n".repeat(120),
                &"m".repeat(120),
            )
            .unwrap(),
            on_channel_one
        );
    }

    fn assert_span(frame: &[u8], prefix: &[u8], byte: u8, count: usize, suffix: &[u8]) {
        assert_eq!(frame.len(), prefix.len() + count + suffix.len());
        assert_eq!(&frame[..prefix.len()], prefix);
        assert!(frame[prefix.len()..prefix.len() + count]
            .iter()
            .all(|item| *item == byte));
        assert_eq!(&frame[prefix.len() + count..], suffix);
    }

    #[test]
    fn amqp1_attach_address_frame_matches_the_vectors() {
        let bare = encode_amqp1_attach(0, "rpc", 0, Amqp1Role::Sender).unwrap();
        assert_eq!(
            bare,
            [
                0x00, 0x00, 0x00, 0x15, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xc0, 0x08, 0x03,
                0xa1, 0x03, 0x72, 0x70, 0x63, 0x43, 0x42,
            ]
        );
        let sender = encode_amqp1_attach_addresses(0, "rpc", 0, Amqp1Role::Sender, "src", "dst")
            .unwrap();
        let golden = [
            0x00, 0x00, 0x00, 0x2d, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xc0, 0x20, 0x07, 0xa1,
            0x03, 0x72, 0x70, 0x63, 0x43, 0x42, 0x40, 0x40, 0x00, 0x53, 0x28, 0xc0, 0x06, 0x01, 0xa1,
            0x03, 0x73, 0x72, 0x63, 0x00, 0x53, 0x29, 0xc0, 0x06, 0x01, 0xa1, 0x03, 0x64, 0x73, 0x74,
        ];
        assert_eq!(sender, golden);
        let mut receiver = golden;
        receiver[20] = 0x41;
        assert_eq!(
            encode_amqp1_attach_addresses(0, "rpc", 0, Amqp1Role::Receiver, "src", "dst").unwrap(),
            receiver
        );
        let mut on_channel_one = golden;
        on_channel_one[6] = 0x00;
        on_channel_one[7] = 0x01;
        assert_eq!(
            encode_amqp1_attach_addresses(1, "rpc", 0, Amqp1Role::Sender, "src", "dst").unwrap(),
            on_channel_one
        );
        assert_eq!(
            encode_amqp1_attach_addresses(0, "rpc", 1, Amqp1Role::Sender, "src", "dst").unwrap(),
            [
                0x00, 0x00, 0x00, 0x2e, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xc0, 0x21, 0x07,
                0xa1, 0x03, 0x72, 0x70, 0x63, 0x52, 0x01, 0x42, 0x40, 0x40, 0x00, 0x53, 0x28, 0xc0,
                0x06, 0x01, 0xa1, 0x03, 0x73, 0x72, 0x63, 0x00, 0x53, 0x29, 0xc0, 0x06, 0x01, 0xa1,
                0x03, 0x64, 0x73, 0x74,
            ]
        );
        assert_eq!(
            encode_amqp1_attach_addresses(0, "rpc", 256, Amqp1Role::Sender, "src", "dst").unwrap(),
            [
                0x00, 0x00, 0x00, 0x31, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xc0, 0x24, 0x07,
                0xa1, 0x03, 0x72, 0x70, 0x63, 0x70, 0x00, 0x00, 0x01, 0x00, 0x42, 0x40, 0x40, 0x00,
                0x53, 0x28, 0xc0, 0x06, 0x01, 0xa1, 0x03, 0x73, 0x72, 0x63, 0x00, 0x53, 0x29, 0xc0,
                0x06, 0x01, 0xa1, 0x03, 0x64, 0x73, 0x74,
            ]
        );
        assert_eq!(
            encode_amqp1_attach_addresses(0, "rpc", 0, Amqp1Role::Sender, "", "dst").unwrap(),
            [
                0x00, 0x00, 0x00, 0x29, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xc0, 0x1c, 0x07,
                0xa1, 0x03, 0x72, 0x70, 0x63, 0x43, 0x42, 0x40, 0x40, 0x00, 0x53, 0x28, 0xc0, 0x02,
                0x01, 0x40, 0x00, 0x53, 0x29, 0xc0, 0x06, 0x01, 0xa1, 0x03, 0x64, 0x73, 0x74,
            ]
        );
        assert_eq!(
            encode_amqp1_attach_addresses(0, "rpc", 0, Amqp1Role::Sender, "src", "").unwrap(),
            [
                0x00, 0x00, 0x00, 0x29, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xc0, 0x1c, 0x07,
                0xa1, 0x03, 0x72, 0x70, 0x63, 0x43, 0x42, 0x40, 0x40, 0x00, 0x53, 0x28, 0xc0, 0x06,
                0x01, 0xa1, 0x03, 0x73, 0x72, 0x63, 0x00, 0x53, 0x29, 0xc0, 0x02, 0x01, 0x40,
            ]
        );
        let both = encode_amqp1_attach_addresses(0, "rpc", 0, Amqp1Role::Sender, "", "").unwrap();
        assert_eq!(
            both,
            [
                0x00, 0x00, 0x00, 0x25, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xc0, 0x18, 0x07,
                0xa1, 0x03, 0x72, 0x70, 0x63, 0x43, 0x42, 0x40, 0x40, 0x00, 0x53, 0x28, 0xc0, 0x02,
                0x01, 0x40, 0x00, 0x53, 0x29, 0xc0, 0x02, 0x01, 0x40,
            ]
        );
        assert_ne!(both, bare);
    }

    #[test]
    fn amqp1_attach_address_name_and_overlong_are_rejected() {
        let empty = encode_amqp1_attach_addresses(0, "", 0, Amqp1Role::Sender, "src", "dst")
            .unwrap_err();
        assert_eq!(empty.to_string(), "AMQP link name is empty");
        let name = "zz\0yy";
        let nul = encode_amqp1_attach_addresses(0, name, 0, Amqp1Role::Sender, "src", "dst")
            .unwrap_err();
        assert_eq!(nul.to_string(), "AMQP link name is rejected");
        assert!(!nul.to_string().contains('\0'));
        assert!(!nul.to_string().contains("zz"));
        assert!(!nul.to_string().contains("yy"));
        let source = "ab\0cd";
        let source_nul =
            encode_amqp1_attach_addresses(0, "rpc", 0, Amqp1Role::Sender, source, "dst")
                .unwrap_err();
        assert_eq!(source_nul.to_string(), "AMQP attach address is rejected");
        assert!(!source_nul.to_string().contains('\0'));
        assert!(!source_nul.to_string().contains("ab"));
        assert!(!source_nul.to_string().contains("cd"));
        let target = "ef\0gh";
        let target_nul =
            encode_amqp1_attach_addresses(0, "rpc", 0, Amqp1Role::Sender, "src", target)
                .unwrap_err();
        assert_eq!(target_nul.to_string(), "AMQP attach address is rejected");
        assert!(!target_nul.to_string().contains("ef"));
        assert!(!target_nul.to_string().contains("gh"));
    }

    #[test]
    fn amqp1_unsettled_frame_matches_the_vectors() {
        let bare = encode_amqp1_attach(0, "rpc", 0, Amqp1Role::Sender).unwrap();
        assert_eq!(
            encode_amqp1_attach_unsettled(0, "rpc", 0, Amqp1Role::Sender, None).unwrap(),
            bare
        );
        let sender = encode_amqp1_attach_unsettled(0, "rpc", 0, Amqp1Role::Sender, Some(&[0x01]))
            .unwrap();
        let golden = [
            0x00, 0x00, 0x00, 0x20, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xc0, 0x13, 0x08, 0xa1,
            0x03, 0x72, 0x70, 0x63, 0x43, 0x42, 0x40, 0x40, 0x40, 0x40, 0xc1, 0x05, 0x02, 0xa0, 0x01,
            0x01, 0x40,
        ];
        assert_eq!(sender, golden);
        let mut receiver = golden;
        receiver[20] = 0x41;
        assert_eq!(
            encode_amqp1_attach_unsettled(0, "rpc", 0, Amqp1Role::Receiver, Some(&[0x01])).unwrap(),
            receiver
        );
        let mut on_channel_one = golden;
        on_channel_one[6] = 0x00;
        on_channel_one[7] = 0x01;
        assert_eq!(
            encode_amqp1_attach_unsettled(1, "rpc", 0, Amqp1Role::Sender, Some(&[0x01])).unwrap(),
            on_channel_one
        );
        let mut zero_tag = golden;
        zero_tag[golden.len() - 2] = 0x00;
        assert_eq!(
            encode_amqp1_attach_unsettled(0, "rpc", 0, Amqp1Role::Sender, Some(&[0x00])).unwrap(),
            zero_tag
        );
        assert_eq!(
            encode_amqp1_attach_unsettled(0, "rpc", 1, Amqp1Role::Sender, Some(&[0x01])).unwrap(),
            [
                0x00, 0x00, 0x00, 0x21, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xc0, 0x14, 0x08,
                0xa1, 0x03, 0x72, 0x70, 0x63, 0x52, 0x01, 0x42, 0x40, 0x40, 0x40, 0x40, 0xc1, 0x05,
                0x02, 0xa0, 0x01, 0x01, 0x40,
            ]
        );
        assert_eq!(
            encode_amqp1_attach_unsettled(0, "rpc", 256, Amqp1Role::Sender, Some(&[0x01])).unwrap(),
            [
                0x00, 0x00, 0x00, 0x24, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xc0, 0x17, 0x08,
                0xa1, 0x03, 0x72, 0x70, 0x63, 0x70, 0x00, 0x00, 0x01, 0x00, 0x42, 0x40, 0x40, 0x40,
                0x40, 0xc1, 0x05, 0x02, 0xa0, 0x01, 0x01, 0x40,
            ]
        );
        let wide = encode_amqp1_attach_unsettled(
            0,
            "rpc",
            0,
            Amqp1Role::Sender,
            Some(&[0x61; 251]),
        )
        .unwrap();
        assert_span(
            &wide,
            &[
                0x00, 0x00, 0x01, 0x20, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xd0, 0x00, 0x00,
                0x01, 0x10, 0x00, 0x00, 0x00, 0x08, 0xa1, 0x03, 0x72, 0x70, 0x63, 0x43, 0x42, 0x40,
                0x40, 0x40, 0x40, 0xc1, 0xff, 0x02, 0xa0, 0xfb,
            ],
            0x61,
            251,
            &[0x40],
        );
        assert_eq!(wide.len(), 288);
        assert!(!wide.contains(&0xd1));
        assert!(!wide.contains(&0xb0));
    }

    #[test]
    fn amqp1_unsettled_tag_and_transaction_name_are_rejected() {
        let empty_name =
            encode_amqp1_attach_unsettled(0, "", 0, Amqp1Role::Sender, None).unwrap_err();
        assert_eq!(empty_name.to_string(), "AMQP link name is empty");
        let name = "zz\0yy";
        let nul_name =
            encode_amqp1_attach_unsettled(0, name, 0, Amqp1Role::Sender, None).unwrap_err();
        assert_eq!(nul_name.to_string(), "AMQP link name is rejected");
        assert!(!nul_name.to_string().contains('\0'));
        assert!(!nul_name.to_string().contains("zz"));
        assert!(!nul_name.to_string().contains("yy"));
        let empty_tag =
            encode_amqp1_attach_unsettled(0, "rpc", 0, Amqp1Role::Sender, Some(&[])).unwrap_err();
        assert_eq!(empty_tag.to_string(), "AMQP unsettled tag is empty");
        let long = vec![0x71; 252];
        let over =
            encode_amqp1_attach_unsettled(0, "rpc", 0, Amqp1Role::Sender, Some(&long)).unwrap_err();
        assert_eq!(over.to_string(), "AMQP frame is too long");
        assert!(!over.to_string().contains("qq"));
        assert_eq!(
            encode_amqp1_declare(0, "").unwrap_err().to_string(),
            "AMQP transaction name is empty"
        );
        assert_eq!(
            encode_amqp1_discharge(0, "").unwrap_err().to_string(),
            "AMQP transaction name is empty"
        );
        let tx = "ab\0cd";
        let declare_nul = encode_amqp1_declare(0, tx).unwrap_err();
        assert_eq!(declare_nul.to_string(), "AMQP transaction name is rejected");
        assert!(!declare_nul.to_string().contains('\0'));
        assert!(!declare_nul.to_string().contains("ab"));
        assert!(!declare_nul.to_string().contains("cd"));
        let discharge_nul = encode_amqp1_discharge(1, tx).unwrap_err();
        assert_eq!(
            discharge_nul.to_string(),
            "AMQP transaction name is rejected"
        );
        assert!(!discharge_nul.to_string().contains("ab"));
    }

    #[test]
    fn amqp1_transaction_frame_matches_the_vectors() {
        assert_eq!(
            encode_amqp1_declare(0, "tx").unwrap(),
            [
                0x00, 0x00, 0x00, 0x12, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x31, 0xc0, 0x05, 0x01,
                0xa1, 0x02, 0x74, 0x78,
            ]
        );
        let declare = encode_amqp1_declare(0, "rpc").unwrap();
        assert_eq!(
            declare,
            [
                0x00, 0x00, 0x00, 0x13, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x31, 0xc0, 0x06, 0x01,
                0xa1, 0x03, 0x72, 0x70, 0x63,
            ]
        );
        let mut on_channel_one = declare;
        on_channel_one[6] = 0x00;
        on_channel_one[7] = 0x01;
        assert_eq!(encode_amqp1_declare(1, "rpc").unwrap(), on_channel_one);
        assert_eq!(
            encode_amqp1_discharge(0, "rpc").unwrap(),
            [
                0x00, 0x00, 0x00, 0x13, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x32, 0xc0, 0x06, 0x01,
                0xa1, 0x03, 0x72, 0x70, 0x63,
            ]
        );
        assert_eq!(
            encode_amqp1_discharge(0, "tx").unwrap(),
            [
                0x00, 0x00, 0x00, 0x12, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x32, 0xc0, 0x05, 0x01,
                0xa1, 0x02, 0x74, 0x78,
            ]
        );
        let wide = encode_amqp1_declare(0, &"a".repeat(256)).unwrap();
        assert_span(
            &wide,
            &[
                0x00, 0x00, 0x01, 0x19, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x31, 0xd0, 0x00, 0x00,
                0x01, 0x09, 0x00, 0x00, 0x00, 0x01, 0xb1, 0x00, 0x00, 0x01, 0x00,
            ],
            0x61,
            256,
            &[],
        );
        assert_eq!(wide.len(), 281);
        assert!(!wide.contains(&0xb0));
        let mut discharge = wide;
        discharge[10] = 0x32;
        assert_eq!(
            encode_amqp1_discharge(0, &"a".repeat(256)).unwrap(),
            discharge
        );
        let close = encode_amqp1_close(0).unwrap();
        assert_eq!(&close[close.len() - 3..], &[0xc0, 0x01, 0x00]);
    }

    #[test]
    fn amqp1_sasl_frame_matches_the_vectors() {
        let sasl = encode_amqp1_sasl_header();
        assert_eq!(sasl, [0x41, 0x4d, 0x51, 0x50, 0x03, 0x01, 0x00, 0x00]);
        assert_eq!(&sasl[5..], &[0x01, 0x00, 0x00]);
        assert_ne!(sasl[4], 0x02);
        assert_eq!(
            encode_amqp1_header(),
            [0x41, 0x4d, 0x51, 0x50, 0x00, 0x01, 0x00, 0x00]
        );
        let mechanisms = encode_amqp1_sasl_mechanisms("PLAIN").unwrap();
        assert_eq!(
            mechanisms,
            [
                0x00, 0x00, 0x00, 0x15, 0x02, 0x01, 0x00, 0x00, 0x00, 0x53, 0x40, 0xc0, 0x08, 0x01,
                0xa3, 0x05, 0x50, 0x4c, 0x41, 0x49, 0x4e,
            ]
        );
        assert!(!mechanisms.contains(&0xe0));
        assert!(!mechanisms.contains(&0xf0));
        assert_eq!(mechanisms[5], 0x01);
        assert_eq!(&mechanisms[6..8], &[0x00, 0x00]);
        let init = encode_amqp1_sasl_init("PLAIN").unwrap();
        assert_eq!(
            init,
            [
                0x00, 0x00, 0x00, 0x15, 0x02, 0x01, 0x00, 0x00, 0x00, 0x53, 0x41, 0xc0, 0x08, 0x01,
                0xa3, 0x05, 0x50, 0x4c, 0x41, 0x49, 0x4e,
            ]
        );
        assert!(!init.contains(&0xe0));
        assert!(!init.contains(&0xf0));
        let init_sym8 = encode_amqp1_sasl_init(&"a".repeat(255)).unwrap();
        assert_span(
            &init_sym8,
            &[
                0x00, 0x00, 0x01, 0x15, 0x02, 0x01, 0x00, 0x00, 0x00, 0x53, 0x41, 0xd0, 0x00, 0x00,
                0x01, 0x05, 0x00, 0x00, 0x00, 0x01, 0xa3, 0xff,
            ],
            0x61,
            255,
            &[],
        );
        assert_eq!(init_sym8.len(), 277);
        let init_sym32 = encode_amqp1_sasl_init(&"a".repeat(256)).unwrap();
        assert_span(
            &init_sym32,
            &[
                0x00, 0x00, 0x01, 0x19, 0x02, 0x01, 0x00, 0x00, 0x00, 0x53, 0x41, 0xd0, 0x00, 0x00,
                0x01, 0x09, 0x00, 0x00, 0x00, 0x01, 0xb3, 0x00, 0x00, 0x01, 0x00,
            ],
            0x61,
            256,
            &[],
        );
        assert_eq!(init_sym32.len(), 281);
        assert!(!init_sym32.contains(&0xb1));
        let mut mechanisms_sym32 = init_sym32;
        mechanisms_sym32[10] = 0x40;
        assert_eq!(
            encode_amqp1_sasl_mechanisms(&"a".repeat(256)).unwrap(),
            mechanisms_sym32
        );
        assert_eq!(
            encode_amqp1_sasl_challenge(&[]).unwrap(),
            [
                0x00, 0x00, 0x00, 0x10, 0x02, 0x01, 0x00, 0x00, 0x00, 0x53, 0x42, 0xc0, 0x03, 0x01,
                0xa0, 0x00,
            ]
        );
        assert_eq!(
            encode_amqp1_sasl_challenge(&[0x01]).unwrap(),
            [
                0x00, 0x00, 0x00, 0x11, 0x02, 0x01, 0x00, 0x00, 0x00, 0x53, 0x42, 0xc0, 0x04, 0x01,
                0xa0, 0x01, 0x01,
            ]
        );
        let zero = encode_amqp1_sasl_challenge(&[0x00]).unwrap();
        assert_eq!(&zero[zero.len() - 3..], &[0xa0, 0x01, 0x00]);
        assert_eq!(
            encode_amqp1_sasl_response(&[0x01]).unwrap(),
            [
                0x00, 0x00, 0x00, 0x11, 0x02, 0x01, 0x00, 0x00, 0x00, 0x53, 0x43, 0xc0, 0x04, 0x01,
                0xa0, 0x01, 0x01,
            ]
        );
        let challenge_vbin8 = encode_amqp1_sasl_challenge(&vec![0x61; 255]).unwrap();
        assert_span(
            &challenge_vbin8,
            &[
                0x00, 0x00, 0x01, 0x15, 0x02, 0x01, 0x00, 0x00, 0x00, 0x53, 0x42, 0xd0, 0x00, 0x00,
                0x01, 0x05, 0x00, 0x00, 0x00, 0x01, 0xa0, 0xff,
            ],
            0x61,
            255,
            &[],
        );
        assert_eq!(challenge_vbin8.len(), 277);
        let challenge_vbin32 = encode_amqp1_sasl_challenge(&vec![0x61; 256]).unwrap();
        assert_span(
            &challenge_vbin32,
            &[
                0x00, 0x00, 0x01, 0x19, 0x02, 0x01, 0x00, 0x00, 0x00, 0x53, 0x42, 0xd0, 0x00, 0x00,
                0x01, 0x09, 0x00, 0x00, 0x00, 0x01, 0xb0, 0x00, 0x00, 0x01, 0x00,
            ],
            0x61,
            256,
            &[],
        );
        assert_eq!(challenge_vbin32.len(), 281);
        assert!(challenge_vbin32.contains(&0xb0));
        let mut response_vbin32 = challenge_vbin32;
        response_vbin32[10] = 0x43;
        assert_eq!(
            encode_amqp1_sasl_response(&vec![0x61; 256]).unwrap(),
            response_vbin32
        );
        let outcome = encode_amqp1_sasl_outcome(Some(0)).unwrap();
        assert_eq!(
            outcome,
            [
                0x00, 0x00, 0x00, 0x10, 0x02, 0x01, 0x00, 0x00, 0x00, 0x53, 0x44, 0xc0, 0x03, 0x01,
                0x50, 0x00,
            ]
        );
        assert!(!outcome.contains(&0x43));
        for code in 1u8..=4 {
            let frame = encode_amqp1_sasl_outcome(Some(code)).unwrap();
            assert_eq!(&frame[frame.len() - 2..], &[0x50, code]);
            assert!(!frame.contains(&0x43));
            assert_eq!(frame[5], 0x01);
            assert_eq!(&frame[6..8], &[0x00, 0x00]);
        }
        let open = encode_amqp1_open("rpc").unwrap();
        assert_eq!(open[5], 0x00);
        let attach = encode_amqp1_attach(0, "rpc", 0, Amqp1Role::Sender).unwrap();
        assert_eq!(attach[5], 0x00);
        assert_eq!(
            encode_amqp1_declare(0, "tx").unwrap(),
            [
                0x00, 0x00, 0x00, 0x12, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x31, 0xc0, 0x05, 0x01,
                0xa1, 0x02, 0x74, 0x78,
            ]
        );
        let close = encode_amqp1_close(0).unwrap();
        assert_eq!(&close[close.len() - 3..], &[0xc0, 0x01, 0x00]);
        assert_eq!(close[5], 0x00);
        let end = encode_amqp1_end(0).unwrap();
        assert_eq!(end[5], 0x00);
        let transfer = encode_amqp1_transfer_data(0, 0, b"{}").unwrap();
        assert_eq!(transfer[5], 0x00);
        assert!(!transfer.contains(&0xb0));
        assert_eq!(
            &transfer[transfer.len() - 7..],
            &[0x75, 0x00, 0x00, 0x00, 0x02, 0x7b, 0x7d]
        );
    }

    #[test]
    fn amqp1_sasl_mechanism_and_outcome_are_rejected() {
        assert_eq!(
            encode_amqp1_sasl_mechanisms("").unwrap_err().to_string(),
            "AMQP SASL mechanism is empty"
        );
        assert_eq!(
            encode_amqp1_sasl_init("").unwrap_err().to_string(),
            "AMQP SASL mechanism is empty"
        );
        let name = "zz\0yy";
        let nul = encode_amqp1_sasl_mechanisms(name).unwrap_err();
        assert_eq!(nul.to_string(), "AMQP SASL mechanism is rejected");
        assert!(!nul.to_string().contains('\0'));
        assert!(!nul.to_string().contains("zz"));
        assert!(!nul.to_string().contains("yy"));
        let init_name = "ab\0cd";
        let init_nul = encode_amqp1_sasl_init(init_name).unwrap_err();
        assert_eq!(init_nul.to_string(), "AMQP SASL mechanism is rejected");
        assert!(!init_nul.to_string().contains('\0'));
        assert!(!init_nul.to_string().contains("ab"));
        assert!(!init_nul.to_string().contains("cd"));
        let high = encode_amqp1_sasl_mechanisms("\u{80}").unwrap_err();
        assert_eq!(high.to_string(), "AMQP SASL mechanism is rejected");
        assert!(!high.to_string().contains('\u{80}'));
        let init_high = encode_amqp1_sasl_init("qq\u{80}").unwrap_err();
        assert_eq!(init_high.to_string(), "AMQP SASL mechanism is rejected");
        assert!(!init_high.to_string().contains("qq"));
        assert!(!init_high.to_string().contains('\u{80}'));
        let wide_high = "\u{e9}".repeat(128);
        let before_width = encode_amqp1_sasl_mechanisms(&wide_high).unwrap_err();
        assert_eq!(
            before_width.to_string(),
            "AMQP SASL mechanism is rejected"
        );
        assert!(!before_width.to_string().contains('\u{e9}'));
        let init_before_width = encode_amqp1_sasl_init(&wide_high).unwrap_err();
        assert_eq!(
            init_before_width.to_string(),
            "AMQP SASL mechanism is rejected"
        );
        assert_eq!(
            encode_amqp1_sasl_outcome(None).unwrap_err().to_string(),
            "AMQP SASL outcome is empty"
        );
        let five = encode_amqp1_sasl_outcome(Some(5)).unwrap_err();
        assert_eq!(five.to_string(), "AMQP SASL outcome is rejected");
        assert!(!five.to_string().contains('5'));
        let upper = encode_amqp1_sasl_outcome(Some(255)).unwrap_err();
        assert_eq!(upper.to_string(), "AMQP SASL outcome is rejected");
        assert!(!upper.to_string().contains("255"));
    }

    #[test]
    fn amqp1_attach_durable_is_the_second_terminus_field() {
        let frame =
            encode_amqp1_attach_durable(0, "rpc", 0, Amqp1Role::Sender, "src", "dst", 1).unwrap();
        assert_eq!(
            frame,
            [
                0x00, 0x00, 0x00, 0x31, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xc0, 0x24, 0x07,
                0xa1, 0x03, 0x72, 0x70, 0x63, 0x43, 0x42, 0x40, 0x40, 0x00, 0x53, 0x28, 0xc0, 0x08,
                0x02, 0xa1, 0x03, 0x73, 0x72, 0x63, 0x52, 0x01, 0x00, 0x53, 0x29, 0xc0, 0x08, 0x02,
                0xa1, 0x03, 0x64, 0x73, 0x74, 0x52, 0x01,
            ]
        );
        let zero =
            encode_amqp1_attach_durable(0, "rpc", 0, Amqp1Role::Sender, "src", "dst", 0).unwrap();
        assert!(zero
            .windows(9)
            .any(|bytes| bytes == [0xc0, 0x07, 0x02, 0xa1, 0x03, 0x73, 0x72, 0x63, 0x43]));
        let two =
            encode_amqp1_attach_durable(0, "rpc", 0, Amqp1Role::Sender, "src", "dst", 2).unwrap();
        assert!(two.windows(2).any(|pair| pair == [0x52, 0x02]));
        let empty =
            encode_amqp1_attach_durable(0, "rpc", 0, Amqp1Role::Sender, "", "dst", 1).unwrap();
        assert!(empty
            .windows(6)
            .any(|bytes| bytes == [0xc0, 0x04, 0x02, 0x40, 0x52, 0x01]));
        let above =
            encode_amqp1_attach_durable(0, "rpc", 0, Amqp1Role::Sender, "src", "dst", 3)
                .unwrap_err();
        assert_eq!(above.to_string(), "AMQP attach durability is rejected");
        assert!(!above.to_string().contains('3'));
        let plain =
            encode_amqp1_attach_addresses(0, "rpc", 0, Amqp1Role::Sender, "src", "dst").unwrap();
        assert!(plain.windows(3).any(|bytes| bytes == [0xc0, 0x06, 0x01]));
        assert!(!plain.windows(2).any(|pair| pair == [0x52, 0x01]));
    }

    #[test]
    fn amqp1_unsettled_map_holds_two_tags() {
        let frame = encode_amqp1_attach_unsettled_pair(
            0,
            "rpc",
            0,
            Amqp1Role::Sender,
            &[0x01],
            &[0x02],
        )
        .unwrap();
        assert!(frame
            .windows(11)
            .any(|bytes| bytes == [0xc1, 0x09, 0x04, 0xa0, 0x01, 0x01, 0x40, 0xa0, 0x01, 0x02, 0x40]));
        assert!(!frame.contains(&0xd1));
        let same = encode_amqp1_attach_unsettled_pair(0, "rpc", 0, Amqp1Role::Sender, b"aa", b"aa")
            .unwrap_err();
        assert_eq!(same.to_string(), "AMQP unsettled tag is rejected");
        assert!(!same.to_string().contains("aa"));
        let empty =
            encode_amqp1_attach_unsettled_pair(0, "rpc", 0, Amqp1Role::Sender, &[], &[0x01])
                .unwrap_err();
        assert_eq!(empty.to_string(), "AMQP unsettled tag is empty");
        let wide = encode_amqp1_attach_unsettled_pair(
            0,
            "rpc",
            0,
            Amqp1Role::Sender,
            &[0x61; 200],
            &[0x62; 200],
        )
        .unwrap_err();
        assert_eq!(wide.to_string(), "AMQP frame is too long");
        let one = encode_amqp1_attach_unsettled(0, "rpc", 0, Amqp1Role::Sender, Some(&[0x01]))
            .unwrap();
        assert!(one
            .windows(7)
            .any(|bytes| bytes == [0xc1, 0x05, 0x02, 0xa0, 0x01, 0x01, 0x40]));
        assert_eq!(
            encode_amqp1_attach_unsettled(0, "rpc", 0, Amqp1Role::Sender, None).unwrap(),
            encode_amqp1_attach(0, "rpc", 0, Amqp1Role::Sender).unwrap()
        );
        let held = encode_amqp1_attach_unsettled(
            0,
            "rpc",
            0,
            Amqp1Role::Sender,
            Some(&[0x61; 251]),
        )
        .unwrap();
        assert!(held.windows(2).any(|pair| pair == [0xc1, 0xff]));
        assert!(!held.contains(&0xd1));
    }

    #[test]
    fn amqp1_disposition_accepted_is_an_empty_list() {
        assert_eq!(
            encode_amqp1_disposition_accepted(0, Amqp1Role::Sender, 0).unwrap(),
            [
                0x00, 0x00, 0x00, 0x18, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x15, 0xc0, 0x0b, 0x05,
                0x42, 0x43, 0x40, 0x40, 0x00, 0x53, 0x24, 0xc0, 0x01, 0x00,
            ]
        );
        let plain = encode_amqp1_disposition(0, Amqp1Role::Sender, 0).unwrap();
        assert!(plain.windows(3).any(|bytes| bytes == [0xc0, 0x03, 0x02]));
        assert!(!plain.windows(3).any(|bytes| bytes == [0x00, 0x53, 0x24]));
        assert!(!plain.contains(&0x45));
    }

    #[test]
    fn amqp1_unsettled_map32_holds_a_wide_tag() {
        let tag = vec![0x61; 252];
        let frame =
            encode_amqp1_attach_unsettled_map32(0, "rpc", 0, Amqp1Role::Sender, &tag).unwrap();
        let prefix = [
            0x00, 0x00, 0x01, 0x27, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xd0, 0x00, 0x00,
            0x01, 0x17, 0x00, 0x00, 0x00, 0x08, 0xa1, 0x03, 0x72, 0x70, 0x63, 0x43, 0x42, 0x40,
            0x40, 0x40, 0x40, 0xd1, 0x00, 0x00, 0x01, 0x03, 0x00, 0x00, 0x00, 0x02, 0xa0, 0xfc,
        ];
        assert_span(&frame, &prefix, 0x61, 252, &[0x40]);
        assert!(!frame.contains(&0xb0));
        let empty =
            encode_amqp1_attach_unsettled_map32(0, "rpc", 0, Amqp1Role::Sender, &[]).unwrap_err();
        assert_eq!(empty.to_string(), "AMQP unsettled tag is empty");
        let narrow =
            encode_amqp1_attach_unsettled_map32(0, "rpc", 0, Amqp1Role::Sender, &[0x01])
                .unwrap_err();
        assert_eq!(narrow.to_string(), "AMQP unsettled map is rejected");
        let over =
            encode_amqp1_attach_unsettled_map32(0, "rpc", 0, Amqp1Role::Sender, &[0x61; 256])
                .unwrap_err();
        assert_eq!(over.to_string(), "AMQP frame is too long");
        let old =
            encode_amqp1_attach_unsettled(0, "rpc", 0, Amqp1Role::Sender, Some(&[0x61; 252]))
                .unwrap_err();
        assert_eq!(old.to_string(), "AMQP frame is too long");
    }

    #[test]
    fn amqp1_attach_coordinator_is_one_symbol() {
        let frame = encode_amqp1_attach_coordinator(0, "rpc", 0, Amqp1Role::Sender).unwrap();
        let mut golden = vec![
            0x00, 0x00, 0x00, 0x37, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x12, 0xc0, 0x2a, 0x07,
            0xa1, 0x03, 0x72, 0x70, 0x63, 0x43, 0x42, 0x40, 0x40, 0x40, 0x00, 0x53, 0x30, 0xc0,
            0x1a, 0x01, 0xa3, 0x17,
        ];
        golden.extend_from_slice(b"amqp:local-transactions");
        assert_eq!(frame, golden);
        assert!(!frame.windows(3).any(|bytes| bytes == [0x00, 0x53, 0x28]));
        assert!(!frame.contains(&0xe0));
        let addresses =
            encode_amqp1_attach_addresses(0, "rpc", 0, Amqp1Role::Sender, "src", "dst").unwrap();
        assert!(addresses.windows(3).any(|bytes| bytes == [0x00, 0x53, 0x29]));
    }

    #[test]
    fn amqp1_disposition_declared_carries_a_txn_id() {
        assert_eq!(
            encode_amqp1_disposition_declared(0, Amqp1Role::Sender, 0, &[0x00]).unwrap(),
            [
                0x00, 0x00, 0x00, 0x1b, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x15, 0xc0, 0x0e, 0x05,
                0x42, 0x43, 0x40, 0x40, 0x00, 0x53, 0x33, 0xc0, 0x04, 0x01, 0xa0, 0x01, 0x00,
            ]
        );
        let wide = encode_amqp1_disposition_declared(0, Amqp1Role::Sender, 0, &[0x61; 32]).unwrap();
        assert!(wide.windows(2).any(|pair| pair == [0xa0, 0x20]));
        assert!(!wide.contains(&0xa1));
        assert!(!wide.contains(&0xb0));
        let empty = encode_amqp1_disposition_declared(0, Amqp1Role::Sender, 0, &[]).unwrap_err();
        assert_eq!(empty.to_string(), "AMQP transaction id is empty");
        let long =
            encode_amqp1_disposition_declared(0, Amqp1Role::Sender, 0, &[0x61; 33]).unwrap_err();
        assert_eq!(long.to_string(), "AMQP transaction id is rejected");
        assert!(!long.to_string().contains("33"));
    }

    #[test]
    fn amqp1_declare_global_id_is_binary() {
        assert_eq!(
            encode_amqp1_declare_global_id(0, &[0x00]).unwrap(),
            [
                0x00, 0x00, 0x00, 0x11, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x31, 0xc0, 0x04, 0x01,
                0xa0, 0x01, 0x00,
            ]
        );
        let empty = encode_amqp1_declare_global_id(0, &[]).unwrap_err();
        assert_eq!(empty.to_string(), "AMQP global id is empty");
        let long = encode_amqp1_declare_global_id(0, &[0x61; 33]).unwrap_err();
        assert_eq!(long.to_string(), "AMQP global id is rejected");
        assert!(!long.to_string().contains("33"));
        let named = encode_amqp1_declare(0, "rpc").unwrap();
        assert!(named.windows(2).any(|pair| pair == [0xa1, 0x03]));
        assert!(!named.contains(&0xa0));
    }

    #[test]
    fn amqp1_discharge_fail_is_the_second_field() {
        assert_eq!(
            encode_amqp1_discharge_fail(0, "rpc", false).unwrap(),
            [
                0x00, 0x00, 0x00, 0x14, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x32, 0xc0, 0x07, 0x02,
                0xa1, 0x03, 0x72, 0x70, 0x63, 0x42,
            ]
        );
        let yes = encode_amqp1_discharge_fail(0, "rpc", true).unwrap();
        assert_eq!(*yes.last().unwrap(), 0x41);
        let absent = encode_amqp1_discharge(0, "rpc").unwrap();
        assert!(absent.windows(3).any(|bytes| bytes == [0xc0, 0x06, 0x01]));
        assert_ne!(absent, yes);
        let empty = encode_amqp1_discharge_fail(0, "", false).unwrap_err();
        assert_eq!(empty.to_string(), "AMQP transaction name is empty");
        let name = "ab\0cd";
        let nul = encode_amqp1_discharge_fail(0, name, false).unwrap_err();
        assert_eq!(nul.to_string(), "AMQP transaction name is rejected");
        assert!(!nul.to_string().contains('\0'));
        assert!(!nul.to_string().contains("ab"));
        assert!(!nul.to_string().contains("cd"));
        assert!(!yes.contains(&0xa0));
    }

    #[test]
    fn amqp1_discharge_txn_id_is_binary() {
        assert_eq!(
            encode_amqp1_discharge_txn_id(0, &[0x00]).unwrap(),
            [
                0x00, 0x00, 0x00, 0x11, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x32, 0xc0, 0x04, 0x01,
                0xa0, 0x01, 0x00,
            ]
        );
        let wide = encode_amqp1_discharge_txn_id(0, &[0x61; 32]).unwrap();
        assert!(wide.windows(2).any(|pair| pair == [0xa0, 0x20]));
        assert!(!wide.contains(&0xa1));
        assert!(!wide.contains(&0xb0));
        let empty = encode_amqp1_discharge_txn_id(0, &[]).unwrap_err();
        assert_eq!(empty.to_string(), "AMQP transaction id is empty");
        let long = encode_amqp1_discharge_txn_id(0, &[0x61; 33]).unwrap_err();
        assert_eq!(long.to_string(), "AMQP transaction id is rejected");
        let named = encode_amqp1_discharge(0, "rpc").unwrap();
        assert!(named.windows(2).any(|pair| pair == [0xa1, 0x03]));
    }

    #[test]
    fn amqp1_transfer_described_data_uses_vbin8() {
        let bare = encode_amqp1_transfer(0, 0).unwrap();
        assert_eq!(
            encode_amqp1_transfer_described_data(0, 0, b"").unwrap(),
            bare
        );
        let body = encode_amqp1_transfer_described_data(0, 0, b"{}").unwrap();
        assert_eq!(
            &body[body.len() - 7..],
            &[0x00, 0x53, 0x75, 0xa0, 0x02, 0x7b, 0x7d]
        );
        let zero = encode_amqp1_transfer_described_data(0, 0, &[0x00]).unwrap();
        assert_eq!(&zero[zero.len() - 6..], &[0x00, 0x53, 0x75, 0xa0, 0x01, 0x00]);
        let old = encode_amqp1_transfer_data(0, 0, b"{}").unwrap();
        assert_eq!(&old[old.len() - 7..], &[0x75, 0x00, 0x00, 0x00, 0x02, 0x7b, 0x7d]);
        assert!(!old.windows(3).any(|bytes| bytes == [0x00, 0x53, 0x75]));
    }

    #[test]
    fn amqp1_transfer_described_data_uses_vbin32() {
        let body = encode_amqp1_transfer_described_data(0, 0, &[0x61; 256]).unwrap();
        let prefix = [
            0x00, 0x00, 0x01, 0x17, 0x02, 0x00, 0x00, 0x00, 0x00, 0x53, 0x14, 0xc0, 0x02, 0x01,
            0x43, 0x00, 0x53, 0x75, 0xb0, 0x00, 0x00, 0x01, 0x00,
        ];
        assert_span(&body, &prefix, 0x61, 256, &[]);
        let old = encode_amqp1_transfer_data(0, 0, &[0x61; 256]).unwrap();
        assert_eq!(&old[old.len() - 261..old.len() - 256], &[0x75, 0x00, 0x00, 0x01, 0x00]);
        assert!(!old.windows(3).any(|bytes| bytes == [0x00, 0x53, 0x75]));
    }

    #[test]
    fn amqp1_transfer_writes_two_data_sections() {
        let frame = encode_amqp1_transfer_two_data(0, 0, b"{}", b"[]").unwrap();
        assert_eq!(
            &frame[frame.len() - 14..],
            &[
                0x75, 0x00, 0x00, 0x00, 0x02, 0x7b, 0x7d, 0x75, 0x00, 0x00, 0x00, 0x02, 0x5b, 0x5d,
            ]
        );
        assert!(!frame.windows(3).any(|bytes| bytes == [0x00, 0x53, 0x75]));
        assert!(!frame.contains(&0x70));
        let first = encode_amqp1_transfer_two_data(0, 0, b"", b"{}").unwrap_err();
        assert_eq!(first.to_string(), "AMQP data section is empty");
        let second = encode_amqp1_transfer_two_data(0, 0, b"{}", b"").unwrap_err();
        assert_eq!(second.to_string(), "AMQP data section is empty");
        assert_eq!(
            encode_amqp1_transfer_data(0, 0, b"").unwrap(),
            encode_amqp1_transfer(0, 0).unwrap()
        );
    }

    #[test]
    fn amqp1_sasl_init_writes_an_initial_response() {
        assert_eq!(
            encode_amqp1_sasl_init_response("PLAIN", &[]).unwrap(),
            [
                0x00, 0x00, 0x00, 0x17, 0x02, 0x01, 0x00, 0x00, 0x00, 0x53, 0x41, 0xc0, 0x0a, 0x02,
                0xa3, 0x05, 0x50, 0x4c, 0x41, 0x49, 0x4e, 0xa0, 0x00,
            ]
        );
        let zero = encode_amqp1_sasl_init_response("PLAIN", &[0x00]).unwrap();
        assert_eq!(&zero[zero.len() - 3..], &[0xa0, 0x01, 0x00]);
        let wide = encode_amqp1_sasl_init_response("PLAIN", &[0x61; 256]).unwrap();
        let prefix = [
            0x00, 0x00, 0x01, 0x20, 0x02, 0x01, 0x00, 0x00, 0x00, 0x53, 0x41, 0xd0, 0x00, 0x00,
            0x01, 0x10, 0x00, 0x00, 0x00, 0x02, 0xa3, 0x05, 0x50, 0x4c, 0x41, 0x49, 0x4e, 0xb0,
            0x00, 0x00, 0x01, 0x00,
        ];
        assert_span(&wide, &prefix, 0x61, 256, &[]);
        let plain = encode_amqp1_sasl_init("PLAIN").unwrap();
        assert!(plain.windows(3).any(|bytes| bytes == [0xc0, 0x08, 0x01]));
        assert!(!plain.contains(&0xa0));
    }

    #[test]
    fn amqp1_sasl_init_writes_a_hostname() {
        assert_eq!(
            encode_amqp1_sasl_init_hostname("PLAIN", "rpc").unwrap(),
            [
                0x00, 0x00, 0x00, 0x1b, 0x02, 0x01, 0x00, 0x00, 0x00, 0x53, 0x41, 0xc0, 0x0e, 0x03,
                0xa3, 0x05, 0x50, 0x4c, 0x41, 0x49, 0x4e, 0x40, 0xa1, 0x03, 0x72, 0x70, 0x63,
            ]
        );
        let high = encode_amqp1_sasl_init_hostname("PLAIN", "é").unwrap();
        assert_eq!(&high[high.len() - 4..], &[0xa1, 0x02, 0xc3, 0xa9]);
        assert!(high.contains(&0x40));
        assert!(!high.windows(2).any(|pair| pair == [0xa0, 0x00]));
        let empty = encode_amqp1_sasl_init_hostname("PLAIN", "").unwrap_err();
        assert_eq!(empty.to_string(), "AMQP SASL hostname is empty");
        let name = "ab\0cd";
        let nul = encode_amqp1_sasl_init_hostname("PLAIN", name).unwrap_err();
        assert_eq!(nul.to_string(), "AMQP SASL hostname is rejected");
        assert!(!nul.to_string().contains('\0'));
        assert!(!nul.to_string().contains("ab"));
        assert!(!nul.to_string().contains("cd"));
    }

    #[test]
    fn amqp1_sasl_outcome_writes_additional_data() {
        assert_eq!(
            encode_amqp1_sasl_outcome_data(0, &[]).unwrap(),
            [
                0x00, 0x00, 0x00, 0x12, 0x02, 0x01, 0x00, 0x00, 0x00, 0x53, 0x44, 0xc0, 0x05, 0x02,
                0x50, 0x00, 0xa0, 0x00,
            ]
        );
        let zero = encode_amqp1_sasl_outcome_data(0, &[0x00]).unwrap();
        assert_eq!(&zero[zero.len() - 3..], &[0xa0, 0x01, 0x00]);
        for code in 1u8..=4 {
            let err = encode_amqp1_sasl_outcome_data(code, &[]).unwrap_err();
            assert_eq!(err.to_string(), "AMQP SASL additional-data is rejected");
            assert!(!err.to_string().contains(char::from(b'0' + code)));
        }
        let plain = encode_amqp1_sasl_outcome(Some(0)).unwrap();
        assert!(!plain.contains(&0xa0));
        assert_eq!(
            encode_amqp1_sasl_outcome(None).unwrap_err().to_string(),
            "AMQP SASL outcome is empty"
        );
        let five = encode_amqp1_sasl_outcome(Some(5)).unwrap_err();
        assert_eq!(five.to_string(), "AMQP SASL outcome is rejected");
    }

    #[test]
    fn amqp1_sasl_mechanisms_are_one_array() {
        let frame = encode_amqp1_sasl_mechanisms_pair("PLAIN", "ANONYMOUS").unwrap();
        assert_eq!(
            frame,
            [
                0x00, 0x00, 0x00, 0x22, 0x02, 0x01, 0x00, 0x00, 0x00, 0x53, 0x40, 0xc0, 0x15, 0x01,
                0xe0, 0x12, 0x02, 0xa3, 0x05, 0x50, 0x4c, 0x41, 0x49, 0x4e, 0x09, 0x41, 0x4e, 0x4f,
                0x4e, 0x59, 0x4d, 0x4f, 0x55, 0x53,
            ]
        );
        let same = encode_amqp1_sasl_mechanisms_pair("PLAIN", "PLAIN").unwrap_err();
        assert_eq!(same.to_string(), "AMQP SASL mechanism is rejected");
        assert!(!same.to_string().contains("PLAIN"));
        let empty = encode_amqp1_sasl_mechanisms_pair("", "PLAIN").unwrap_err();
        assert_eq!(empty.to_string(), "AMQP SASL mechanism is empty");
        let one = encode_amqp1_sasl_mechanisms("PLAIN").unwrap();
        assert!(one.windows(2).any(|pair| pair == [0xa3, 0x05]));
        assert!(!one.contains(&0xe0));
    }

    #[test]
    fn amqp1_sasl_symbol_accepts_a_space() {
        assert_eq!(
            encode_amqp1_sasl_mechanisms("A B").unwrap(),
            [
                0x00, 0x00, 0x00, 0x13, 0x02, 0x01, 0x00, 0x00, 0x00, 0x53, 0x40, 0xc0, 0x06, 0x01,
                0xa3, 0x03, 0x41, 0x20, 0x42,
            ]
        );
        let high = encode_amqp1_sasl_mechanisms("\u{80}").unwrap_err();
        assert_eq!(high.to_string(), "AMQP SASL mechanism is rejected");
        assert!(!high.to_string().contains('\u{80}'));
        assert_eq!(
            encode_amqp1_sasl_mechanisms("").unwrap_err().to_string(),
            "AMQP SASL mechanism is empty"
        );
        let name = "ab\0cd";
        let nul = encode_amqp1_sasl_mechanisms(name).unwrap_err();
        assert_eq!(nul.to_string(), "AMQP SASL mechanism is rejected");
        assert!(!nul.to_string().contains('\0'));
        assert!(!nul.to_string().contains("ab"));
        let wide = encode_amqp1_sasl_mechanisms(&"a".repeat(256)).unwrap();
        assert!(wide.windows(4).any(|bytes| bytes == [0xb3, 0x00, 0x00, 0x01]));
    }
}
