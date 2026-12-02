#![no_main]

use json_rpc_core::{Dialect, DialectSet, MAX_MESSAGE_BYTES, decode_message};
use json_rpc_quic::{CONTROL_PING, CONTROL_PONG};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if data == CONTROL_PING || data == CONTROL_PONG {
        return;
    }
    if data.len() > MAX_MESSAGE_BYTES {
        return;
    }
    let mut allowed = DialectSet::empty();
    allowed.insert(Dialect::V2);
    allowed.insert(Dialect::V3);
    allowed.insert(Dialect::V4);
    let _ = decode_message(data, allowed);
});
