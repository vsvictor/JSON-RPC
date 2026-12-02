#![no_main]

use json_rpc_core::{Dialect, DialectSet, MAX_MESSAGE_BYTES, decode_message};
use json_rpc_tcp::{ConnectionFraming, Decode};
use json_rpc_websockets::EnvelopeCodec;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if data.len() > MAX_MESSAGE_BYTES + 10 {
        return;
    }
    let mut allowed = DialectSet::empty();
    allowed.insert(Dialect::V2);
    allowed.insert(Dialect::V3);
    allowed.insert(Dialect::V4);
    let mut buffer = data.to_vec();
    let codec = EnvelopeCodec;
    loop {
        match codec.decode(&mut buffer) {
            Ok(Decode::Document(document)) => {
                let _ = decode_message(&document, allowed);
            }
            Ok(Decode::Ping(_) | Decode::Pong(_) | Decode::Close) => {}
            Ok(Decode::Need) | Err(_) => return,
        }
    }
});
