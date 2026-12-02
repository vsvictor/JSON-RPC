#![no_main]

use json_rpc_core::{Dialect, DialectSet, decode_message};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let mut allowed = DialectSet::empty();
    allowed.insert(Dialect::V2);
    allowed.insert(Dialect::V3);
    allowed.insert(Dialect::V4);
    let _ = decode_message(data, allowed);
});
