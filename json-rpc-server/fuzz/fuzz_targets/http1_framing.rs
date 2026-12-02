#![no_main]

use json_rpc_core::{Dialect, DialectSet, MAX_MESSAGE_BYTES, decode_message};
use json_rpc_tcp::{ConnectionFraming, Decode, LineCodec};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if data.len() > MAX_MESSAGE_BYTES {
        return;
    }
    let mut allowed = DialectSet::empty();
    allowed.insert(Dialect::V2);
    allowed.insert(Dialect::V3);
    allowed.insert(Dialect::V4);
    if !data.contains(&b'\n') {
        let _ = decode_message(data, allowed);
        return;
    }
    let mut buffer = data.to_vec();
    let codec = LineCodec;
    loop {
        match codec.decode(&mut buffer) {
            Ok(Decode::Document(document)) => {
                let _ = decode_message(&document, allowed);
            }
            Ok(Decode::Ping(_) | Decode::Pong(_)) => {}
            Ok(Decode::Need | Decode::Close) | Err(_) => return,
        }
    }
});
