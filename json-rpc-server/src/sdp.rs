//! SDP for `rpc.sdp`. A success returns the same string.
//!
//! Six through fourteen CRLF lines. Optional `i=`, `b=`, `k=`, `r=`, and `z=`
//! sit in the named order. One `c=` is at session level, or one `c=` under
//! every `m=` when the session has none. The `m=` protocol is `RTP/AVP`,
//! `RTP/SAVP`, `RTP/AVPF`, or `RTP/SAVPF`. A lone LF is refused. `k=` does not
//! change the RTP packet, and the packet is not encrypted.

use serde_json::{Value, json};

use crate::RpcError;

/// `{"sdp": <the same text>}` when `params` is one object with a string `sdp`.
pub(crate) fn call(params: Value) -> Result<Value, RpcError> {
    let Value::Object(mut object) = params else {
        return Err(RpcError::invalid_params());
    };
    if object.len() != 1 {
        return Err(RpcError::invalid_params());
    }
    let Some(Value::String(sdp)) = object.remove("sdp") else {
        return Err(RpcError::invalid_params());
    };
    if !accepted(&sdp) {
        return Err(RpcError::invalid_params());
    }
    Ok(json!({ "sdp": sdp }))
}

/// `v=`, `o=`, `s=`, the optional session lines, then one, two, or three `m=`.
///
/// Session order is `i=` before `c=`, then `b=` after `c=` or after `i=` when
/// there is no `c=`, then `t=`, then `r=` directly after `t=`, then `z=`
/// directly after `t=` or `r=`, then `k=` before the first `m=`. A second line
/// of the same kind at session level is refused.
fn accepted(text: &str) -> bool {
    let Some(lines) = crlf_lines(text) else {
        return false;
    };
    if !version(lines[0]) {
        return false;
    }
    let Some(origin_addr) = lines.get(1).and_then(|line| origin(line)) else {
        return false;
    };
    if lines.get(2).is_none_or(|line| !session_name(line)) {
        return false;
    }
    let mut index = 3usize;
    let mut saw_info = false;
    if lines.get(index).is_some_and(|line| line.starts_with("i=")) {
        if !info_line(lines[index]) {
            return false;
        }
        saw_info = true;
        index += 1;
        if lines.get(index).is_some_and(|line| line.starts_with("i=")) {
            return false;
        }
    }
    let mut session_c = false;
    if lines.get(index).is_some_and(|line| line.starts_with("c=")) {
        let Some(addr) = connection(lines[index]) else {
            return false;
        };
        if addr != origin_addr {
            return false;
        }
        session_c = true;
        index += 1;
        if lines.get(index).is_some_and(|line| line.starts_with("c=")) {
            return false;
        }
    }
    if lines.get(index).is_some_and(|line| line.starts_with("b=")) {
        if !(session_c || saw_info) || !bandwidth(lines[index]) {
            return false;
        }
        index += 1;
        if lines.get(index).is_some_and(|line| line.starts_with("b=")) {
            return false;
        }
    }
    if lines.get(index).is_none_or(|line| !timing(line)) {
        return false;
    }
    index += 1;
    if lines.get(index).is_some_and(|line| line.starts_with("r=")) {
        if !repeat_line(lines[index]) {
            return false;
        }
        index += 1;
        if lines.get(index).is_some_and(|line| line.starts_with("r=")) {
            return false;
        }
    }
    if lines.get(index).is_some_and(|line| line.starts_with("z=")) {
        if !zone_line(lines[index]) {
            return false;
        }
        index += 1;
        if lines.get(index).is_some_and(|line| line.starts_with("z=")) {
            return false;
        }
    }
    if lines.get(index).is_some_and(|line| line.starts_with("k=")) {
        if !key_line(lines[index]) {
            return false;
        }
        index += 1;
        if lines.get(index).is_some_and(|line| line.starts_with("k=")) {
            return false;
        }
    }
    sections(&lines[index..], session_c, origin_addr)
}

/// Six through fourteen CRLF records and nothing after the last one.
/// The fifteenth CR fails. A bare LF or CR fails.
fn crlf_lines(text: &str) -> Option<Vec<&str>> {
    let bytes = text.as_bytes();
    if bytes.is_empty() {
        return None;
    }
    let mut lines = Vec::with_capacity(14);
    let mut start = 0;
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'\n' => return None,
            b'\r' => {
                if bytes.get(index + 1) != Some(&b'\n') || lines.len() == 14 {
                    return None;
                }
                lines.push(text.get(start..index)?);
                index += 2;
                start = index;
            }
            _ => index += 1,
        }
    }
    if start != bytes.len() || !(6..=14).contains(&lines.len()) {
        return None;
    }
    Some(lines)
}

/// `a=rtpmap:<fmt> <token>/<clock>` or the same form with `/<channels>`.
///
/// `fmt` is the payload type on this same `m=` line. One space after the
/// number. No space around `/`. `token` is one or more RFC 8866 §9
/// `token-char`. `clock` and `channels` are canonical decimals from 1 that
/// fit in `u64`. A second slash, an empty segment, `0`, and a leading zero
/// are refused. The form without channels stays accepted.
fn rtpmap(line: &str, fmt: &str) -> bool {
    let Some(rest) = line.strip_prefix("a=rtpmap:") else {
        return false;
    };
    let Some(rest) = rest.strip_prefix(fmt) else {
        return false;
    };
    let Some(rest) = rest.strip_prefix(" ") else {
        return false;
    };
    let mut parts = rest.split('/');
    let Some(token) = parts.next() else {
        return false;
    };
    let Some(clock) = parts.next() else {
        return false;
    };
    let channels = parts.next();
    if parts.next().is_some() {
        return false;
    }
    token_chars(token)
        && canonical_u64(clock).is_some_and(|value| value >= 1)
        && channels.is_none_or(|text| canonical_u64(text).is_some_and(|value| value >= 1))
}

/// `a=fmtp:96 <token>=<token>`. One space after `96`. Exactly one `=`.
///
/// Name and value are RFC 8866 §9 `token-char`. A space, a second `=`, a
/// semicolon, and an empty side are refused.
fn fmtp(line: &str) -> bool {
    let Some(rest) = line.strip_prefix("a=fmtp:96 ") else {
        return false;
    };
    let Some((name, value)) = rest.split_once('=') else {
        return false;
    };
    !value.contains('=') && token_chars(name) && token_chars(value)
}

/// RFC 8866 §9 `token-char`: excludes space and `/`.
fn token_chars(text: &str) -> bool {
    let bytes = text.as_bytes();
    !bytes.is_empty()
        && bytes.iter().all(|byte| {
            matches!(
                byte,
                0x21 | 0x23..=0x27 | 0x2A..=0x2B | 0x2D..=0x2E | 0x30..=0x39 | 0x41..=0x5A | 0x5E..=0x7E
            )
        })
}

fn version(line: &str) -> bool {
    line == "v=0"
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum NetAddr {
    V4,
    V6,
}

fn origin(line: &str) -> Option<NetAddr> {
    let Some(rest) = line.strip_prefix("o=") else {
        return None;
    };
    let Some([user, session, version, net, address, host]) = fields(rest) else {
        return None;
    };
    if !user_name(user)
        || canonical_u64(session).is_none()
        || canonical_u64(version).is_none()
        || net != "IN"
    {
        return None;
    }
    net_addr(address, host)
}

fn connection(line: &str) -> Option<NetAddr> {
    let Some(rest) = line.strip_prefix("c=") else {
        return None;
    };
    let Some([net, address, host]) = fields(rest) else {
        return None;
    };
    if net != "IN" {
        return None;
    }
    net_addr(address, host)
}

fn net_addr(addrtype: &str, host: &str) -> Option<NetAddr> {
    match addrtype {
        "IP4" if ipv4(host) => Some(NetAddr::V4),
        "IP6" if ipv6(host) => Some(NetAddr::V6),
        _ => None,
    }
}

fn timing(line: &str) -> bool {
    let Some(rest) = line.strip_prefix("t=") else {
        return false;
    };
    let Some([start, stop]) = fields(rest) else {
        return false;
    };
    canonical_u64(start).is_some() && canonical_u64(stop).is_some()
}

/// `%x21`–`%x7E`. `-` is inside the range. Space and an empty name are not.
fn user_name(text: &str) -> bool {
    let bytes = text.as_bytes();
    !bytes.is_empty() && bytes.iter().all(|byte| (0x21..=0x7E).contains(byte))
}

/// `text`: one or more bytes other than NUL. CR and LF never sit inside a line.
fn text_bytes(text: &str) -> bool {
    let bytes = text.as_bytes();
    !bytes.is_empty() && !bytes.contains(&0)
}

fn session_name(line: &str) -> bool {
    line.strip_prefix("s=").is_some_and(text_bytes)
}

fn info_line(line: &str) -> bool {
    line.strip_prefix("i=").is_some_and(text_bytes)
}

/// `b=<token>:<canonical decimal>`. An empty side or a missing colon fails.
fn bandwidth(line: &str) -> bool {
    let Some(rest) = line.strip_prefix("b=") else {
        return false;
    };
    let Some((token, value)) = rest.split_once(':') else {
        return false;
    };
    token_chars(token) && canonical_u64(value).is_some()
}

/// `prompt`, `clear:<text>`, `base64:<alphabet>`, or `uri:<text without a space>`.
fn key_line(line: &str) -> bool {
    let Some(rest) = line.strip_prefix("k=") else {
        return false;
    };
    if rest == "prompt" {
        return true;
    }
    let Some((method, value)) = rest.split_once(':') else {
        return false;
    };
    if value.is_empty() {
        return false;
    }
    match method {
        "clear" => text_bytes(value),
        "base64" => base64_alphabet(value),
        "uri" => text_bytes(value) && !value.contains(' '),
        _ => false,
    }
}

fn base64_alphabet(text: &str) -> bool {
    let bytes = text.as_bytes();
    !bytes.is_empty()
        && bytes.iter().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/' | b'=')
        })
}

/// Interval, duration, and one or more offsets. Each field is a canonical
/// decimal with an optional suffix `d`, `h`, `m`, or `s`.
fn repeat_line(line: &str) -> bool {
    let Some(rest) = line.strip_prefix("r=") else {
        return false;
    };
    if rest.is_empty() || rest.starts_with(' ') || rest.ends_with(' ') || rest.contains("  ") {
        return false;
    }
    let mut count = 0usize;
    for field in rest.split(' ') {
        if !typed_time(field) {
            return false;
        }
        count += 1;
    }
    count >= 3
}

/// One or more pairs. Time has no suffix. The offset may start with `-`.
fn zone_line(line: &str) -> bool {
    let Some(rest) = line.strip_prefix("z=") else {
        return false;
    };
    if rest.is_empty() || rest.starts_with(' ') || rest.ends_with(' ') || rest.contains("  ") {
        return false;
    }
    let mut fields = rest.split(' ');
    let mut pairs = 0usize;
    loop {
        let Some(time) = fields.next() else {
            break;
        };
        let Some(offset) = fields.next() else {
            return false;
        };
        if canonical_u64(time).is_none() || !zone_offset(offset) {
            return false;
        }
        pairs += 1;
    }
    pairs >= 1
}

fn typed_time(text: &str) -> bool {
    let number = match text.as_bytes().last() {
        Some(b'd' | b'h' | b'm' | b's') => &text[..text.len() - 1],
        _ => text,
    };
    canonical_u64(number).is_some()
}

fn zone_offset(text: &str) -> bool {
    typed_time(text.strip_prefix('-').unwrap_or(text))
}

/// One, two, or three `m=` lines. Every line shares one protocol.
///
/// One `m=` carries one fmt from 0 to 127, or the pair `96 97`. A lone fmt
/// `97` on that single `m=` is refused. Two `m=` lines are fmt `96` and fmt
/// `97`, and each opens with `a=rtpmap`. A third `m=` is fmt `96` or `97` and
/// also opens with `a=rtpmap`. Under one `m=`, `i=` is first, then `c=` when
/// the session has none, then `b=`, then `k=`, then at most two `a=`. A second
/// `a=` is `a=fmtp:96` beside one `a=rtpmap` of a listed fmt when `96` is on
/// the line, or, on `96 97`, the other fmt's single `a=rtpmap`. A second
/// `a=rtpmap` of the same fmt, a second `a=fmtp:96`, a third `a=`, and a
/// fourth `m=` are refused.
fn sections(lines: &[&str], session_c: bool, origin_addr: NetAddr) -> bool {
    let mut index = 0;
    let mut count = 0usize;
    let mut proto: Option<&str> = None;
    let mut fmts = [["", ""]; 3];
    let mut fmt_lens = [0usize; 3];
    let mut opened = [false; 3];
    while index < lines.len() {
        if count == 3 {
            return false;
        }
        let Some((line_proto, line_fmts, fmt_len)) = media_line(lines[index]) else {
            return false;
        };
        match proto {
            Some(seen) if seen != line_proto => return false,
            Some(_) => {}
            None => proto = Some(line_proto),
        }
        index += 1;
        if index < lines.len() && lines[index].starts_with("i=") {
            if !info_line(lines[index]) {
                return false;
            }
            index += 1;
            if index < lines.len() && lines[index].starts_with("i=") {
                return false;
            }
        }
        let mut saw_media_c = false;
        if index < lines.len() && lines[index].starts_with("c=") {
            if session_c {
                return false;
            }
            let Some(addr) = connection(lines[index]) else {
                return false;
            };
            if addr != origin_addr {
                return false;
            }
            saw_media_c = true;
            index += 1;
            if index < lines.len() && lines[index].starts_with("c=") {
                return false;
            }
        }
        if !session_c && !saw_media_c {
            return false;
        }
        if index < lines.len() && lines[index].starts_with("b=") {
            if !bandwidth(lines[index]) {
                return false;
            }
            index += 1;
            if index < lines.len() && lines[index].starts_with("b=") {
                return false;
            }
        }
        if index < lines.len() && lines[index].starts_with("k=") {
            if !key_line(lines[index]) {
                return false;
            }
            index += 1;
            if index < lines.len() && lines[index].starts_with("k=") {
                return false;
            }
        }
        let mut attr_len = 0usize;
        let mut saw_rtpmap = false;
        let mut saw_fmtp = false;
        let mut mapped = [false; 2];
        while index < lines.len() && lines[index].starts_with("a=") {
            if attr_len == 2 {
                return false;
            }
            let listed = &line_fmts[..fmt_len];
            if let Some(pos) = listed.iter().position(|fmt| rtpmap(lines[index], fmt)) {
                if mapped[pos] {
                    return false;
                }
                mapped[pos] = true;
                if attr_len == 0 {
                    saw_rtpmap = true;
                }
            } else if fmtp_for(lines[index], listed) {
                if saw_fmtp {
                    return false;
                }
                saw_fmtp = true;
            } else {
                return false;
            }
            attr_len += 1;
            index += 1;
        }
        if attr_len == 2 {
            let maps = mapped[..fmt_len].iter().filter(|seen| **seen).count();
            let pair_ok = if saw_fmtp {
                maps == 1
            } else {
                fmt_len == 2 && maps == 2
            };
            if !pair_ok {
                return false;
            }
        }
        if index < lines.len() && !lines[index].starts_with("m=") {
            return false;
        }
        fmts[count] = line_fmts;
        fmt_lens[count] = fmt_len;
        opened[count] = saw_rtpmap;
        count += 1;
    }
    match count {
        1 => match fmt_lens[0] {
            1 => fmts[0][0] != "97",
            2 => fmts[0][0] == "96" && fmts[0][1] == "97",
            _ => false,
        },
        2 => {
            one_fmt(&fmts[0], fmt_lens[0], "96")
                && one_fmt(&fmts[1], fmt_lens[1], "97")
                && opened[0]
                && opened[1]
        }
        3 => {
            one_fmt(&fmts[0], fmt_lens[0], "96")
                && one_fmt(&fmts[1], fmt_lens[1], "97")
                && (one_fmt(&fmts[2], fmt_lens[2], "96") || one_fmt(&fmts[2], fmt_lens[2], "97"))
                && opened[0]
                && opened[1]
                && opened[2]
        }
        _ => false,
    }
}

fn one_fmt(fmts: &[&str; 2], len: usize, fmt: &str) -> bool {
    len == 1 && fmts[0] == fmt
}

fn fmtp_for(line: &str, fmts: &[&str]) -> bool {
    fmts.contains(&"96") && fmtp(line)
}

/// Media `token`, one port, one of the four protocols, and one fmt or `96 97`.
fn media_line(line: &str) -> Option<(&'static str, [&str; 2], usize)> {
    let Some(rest) = line.strip_prefix("m=") else {
        return None;
    };
    if rest.is_empty() || rest.starts_with(' ') || rest.ends_with(' ') || rest.contains("  ") {
        return None;
    }
    let mut parts = [""; 5];
    let mut count = 0usize;
    for part in rest.split(' ') {
        if count == 5 {
            return None;
        }
        parts[count] = part;
        count += 1;
    }
    if count != 4 && count != 5 {
        return None;
    }
    let proto = match parts[2] {
        "RTP/AVP" => "RTP/AVP",
        "RTP/SAVP" => "RTP/SAVP",
        "RTP/AVPF" => "RTP/AVPF",
        "RTP/SAVPF" => "RTP/SAVPF",
        _ => return None,
    };
    let fmt_len = count - 3;
    let fmts = [parts[3], if fmt_len == 2 { parts[4] } else { "" }];
    let fmts_ok = match fmt_len {
        1 => canonical_u64(fmts[0]).is_some_and(|value| value <= 127),
        2 => fmts[0] == "96" && fmts[1] == "97",
        _ => false,
    };
    if token_chars(parts[0])
        && canonical_u64(parts[1]).is_some_and(|value| value <= 65_535)
        && fmts_ok
    {
        Some((proto, fmts, fmt_len))
    } else {
        None
    }
}

/// One space between fields. No space at either end.
fn fields<const N: usize>(text: &str) -> Option<[&str; N]> {
    if text.is_empty() || text.starts_with(' ') || text.ends_with(' ') || text.contains("  ") {
        return None;
    }
    let mut parts = [""; N];
    let mut count = 0;
    for part in text.split(' ') {
        if count == N {
            return None;
        }
        parts[count] = part;
        count += 1;
    }
    if count != N {
        return None;
    }
    Some(parts)
}

/// `0`, or digits with no leading zero, that fit in `u64`.
fn canonical_u64(text: &str) -> Option<u64> {
    if text == "0" {
        return Some(0);
    }
    let bytes = text.as_bytes();
    if bytes
        .first()
        .is_none_or(|byte| !byte.is_ascii_digit() || *byte == b'0')
    {
        return None;
    }
    if !bytes.iter().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn ipv4(text: &str) -> bool {
    let mut parts = text.split('.');
    for _ in 0..4 {
        let Some(part) = parts.next() else {
            return false;
        };
        let Some(value) = canonical_u64(part) else {
            return false;
        };
        if value > 255 {
            return false;
        }
    }
    parts.next().is_none()
}

/// Canonical RFC 5952 text. `%`, `/`, and `.` are refused. `Display` must
/// write the same bytes. This does not open a socket.
fn ipv6(text: &str) -> bool {
    if text.contains('%') || text.contains('/') || text.contains('.') {
        return false;
    }
    let Ok(addr) = text.parse::<std::net::Ipv6Addr>() else {
        return false;
    };
    addr.to_string() == text
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::{RegistrationError, RpcServer};

    const GOLDEN: &str = "\
v=0\r\n\
o=- 0 0 IN IP4 127.0.0.1\r\n\
s=-\r\n\
c=IN IP4 127.0.0.1\r\n\
t=0 0\r\n\
m=audio 9 RTP/AVP 96\r\n";

    const SECOND: &str = "\
v=0\r\n\
o=- 1 2 IN IP4 192.0.2.1\r\n\
s=-\r\n\
c=IN IP4 192.0.2.1\r\n\
t=0 0\r\n\
m=audio 9 RTP/AVP 96\r\n";

    const OTHER_TIME_AND_PORT: &str = "\
v=0\r\n\
o=- 1 2 IN IP4 192.0.2.1\r\n\
s=-\r\n\
c=IN IP4 192.0.2.1\r\n\
t=10 20\r\n\
m=audio 0 RTP/AVP 96\r\n";

    async fn call(params: Value, id: i64) -> Value {
        let server = RpcServer::new();
        let body = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "rpc.sdp",
            "params": params,
        }))
        .unwrap();
        serde_json::from_slice(&server.handle_bytes(&body).await.unwrap()).unwrap()
    }

    fn assert_same(response: &Value, sdp: &str, id: i64) {
        assert_eq!(response["jsonrpc"], "2.0");
        assert_eq!(response["id"], id);
        assert!(response.get("error").is_none());
        assert_eq!(response["result"].as_object().unwrap().len(), 1);
        assert_eq!(response["result"]["sdp"], sdp);
        assert!(sdp.as_bytes().ends_with(b"\r\n"));
    }

    fn assert_invalid(response: &Value) {
        assert_eq!(response["error"]["code"], -32602);
        assert_eq!(response["error"]["message"], "Invalid params");
        assert!(response["error"].get("data").is_none());
        assert!(response.get("result").is_none());
    }

    fn crlf(rows: &[&str]) -> String {
        let mut text = String::new();
        for row in rows {
            text.push_str(row);
            text.push_str("\r\n");
        }
        text
    }

    async fn expect_same(text: &str, id: i64) {
        let response = call(json!({ "sdp": text }), id).await;
        assert_same(&response, text, id);
    }

    async fn expect_invalid(text: &str) {
        let response = call(json!({ "sdp": text }), 8).await;
        assert_invalid(&response);
        assert_eq!(response["id"], 8);
        assert_eq!(response["jsonrpc"], "2.0");
    }

    #[tokio::test]
    async fn rpc_sdp_golden_and_second_origin_are_returned_unchanged() {
        assert_eq!(
            GOLDEN.as_bytes(),
            b"v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\ns=-\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\nm=audio 9 RTP/AVP 96\r\n"
        );
        let golden = call(json!({ "sdp": GOLDEN }), 4).await;
        assert_same(&golden, GOLDEN, 4);
        let second = call(json!({ "sdp": SECOND }), 5).await;
        assert_same(&second, SECOND, 5);
        let other = call(json!({ "sdp": OTHER_TIME_AND_PORT }), 6).await;
        assert_same(&other, OTHER_TIME_AND_PORT, 6);
    }

    #[tokio::test]
    async fn rpc_sdp_accepts_one_rtpmap_after_the_media_line() {
        let map = "a=rtpmap:96 json-rpc/8000\r\n";
        let golden = format!("{GOLDEN}{map}");
        let response = call(json!({ "sdp": &golden }), 7).await;
        assert_same(&response, &golden, 7);
        let second = format!("{SECOND}{map}");
        let response = call(json!({ "sdp": &second }), 9).await;
        assert_same(&response, &second, 9);
        let opus = format!("{GOLDEN}a=rtpmap:96 opus/48000\r\n");
        let response = call(json!({ "sdp": &opus }), 10).await;
        assert_same(&response, &opus, 10);
        let opus_second = format!("{SECOND}a=rtpmap:96 opus/48000\r\n");
        let response = call(json!({ "sdp": &opus_second }), 11).await;
        assert_same(&response, &opus_second, 11);
        for (id, map) in [
            (12, "a=rtpmap:96 json-rpc/8000/2\r\n"),
            (14, "a=rtpmap:96 json-rpc/8000/1\r\n"),
            (16, "a=fmtp:96 level=0\r\n"),
        ] {
            let golden = format!("{GOLDEN}{map}");
            let response = call(json!({ "sdp": &golden }), id).await;
            assert_same(&response, &golden, id);
            let second = format!("{SECOND}{map}");
            let response = call(json!({ "sdp": &second }), id + 1).await;
            assert_same(&response, &second, id + 1);
        }
    }

    #[tokio::test]
    async fn rpc_sdp_rejects_the_named_texts() {
        let without_media = "\
v=0\r\n\
o=- 0 0 IN IP4 127.0.0.1\r\n\
s=-\r\n\
c=IN IP4 127.0.0.1\r\n\
t=0 0\r\n";
        let version = GOLDEN.replacen("v=0\r\n", "v=1\r\n", 1);
        let lone_lf = GOLDEN.replace("\r\n", "\n");
        let octet = GOLDEN.replacen("127.0.0.1", "127.0.0.01", 1);
        let session = GOLDEN.replacen("o=- 0 ", "o=- 01 ", 1);
        let port_wide = GOLDEN.replacen("m=audio 9 ", "m=audio 65536 ", 1);
        let port_zero = GOLDEN.replacen("m=audio 9 ", "m=audio 09 ", 1);
        let bare = format!("{GOLDEN}a=rtpmap:96\r\n");
        let other_type = format!("{GOLDEN}a=rtpmap:97 json-rpc/8000\r\n");
        let fmtp = format!("{GOLDEN}a=fmtp:96 0\r\n");
        let channels_zero = format!("{GOLDEN}a=rtpmap:96 json-rpc/8000/0\r\n");
        let channels_leading = format!("{GOLDEN}a=rtpmap:96 json-rpc/8000/02\r\n");
        let channels_empty = format!("{GOLDEN}a=rtpmap:96 json-rpc/8000/\r\n");
        let channels_two = format!("{GOLDEN}a=rtpmap:96 json-rpc/8000/2/2\r\n");
        let fmtp_name = format!("{GOLDEN}a=fmtp:96 level\r\n");
        let fmtp_empty_value = format!("{GOLDEN}a=fmtp:96 level=\r\n");
        let fmtp_empty_name = format!("{GOLDEN}a=fmtp:96 =0\r\n");
        let fmtp_tight = format!("{GOLDEN}a=fmtp:96level=0\r\n");
        let fmtp_gap = format!("{GOLDEN}a=fmtp:96  level=0\r\n");
        let fmtp_extra = format!("{GOLDEN}a=fmtp:96 level=0 extra\r\n");
        let fmtp_other = format!("{GOLDEN}a=fmtp:97 level=0\r\n");
        let ptime = format!("{GOLDEN}a=ptime:20\r\n");
        let third_attr = format!(
            "{GOLDEN}a=rtpmap:96 json-rpc/8000\r\na=fmtp:96 level=0\r\na=fmtp:96 mode=1\r\n"
        );
        let same_fmt =
            format!("{GOLDEN}a=rtpmap:96 json-rpc/8000\r\na=rtpmap:96 opus/48000\r\n");
        let two_fmtp = format!("{GOLDEN}a=fmtp:96 level=0\r\na=fmtp:96 mode=1\r\n");
        let leading_zero = format!("{GOLDEN}a=rtpmap:96 json-rpc/08000\r\n");
        let clock_zero = format!("{GOLDEN}a=rtpmap:96 json-rpc/0\r\n");
        let before_media = "\
v=0\r\n\
o=- 0 0 IN IP4 127.0.0.1\r\n\
s=-\r\n\
c=IN IP4 127.0.0.1\r\n\
t=0 0\r\n\
a=rtpmap:96 json-rpc/8000\r\n\
m=audio 9 RTP/AVP 96\r\n";
        let seventh_lf = format!("{GOLDEN}a=rtpmap:96 json-rpc/8000\n");
        let rejected = [
            without_media,
            version.as_str(),
            "",
            lone_lf.as_str(),
            octet.as_str(),
            session.as_str(),
            port_wide.as_str(),
            port_zero.as_str(),
            bare.as_str(),
            other_type.as_str(),
            fmtp.as_str(),
            channels_zero.as_str(),
            channels_leading.as_str(),
            channels_empty.as_str(),
            channels_two.as_str(),
            fmtp_name.as_str(),
            fmtp_empty_value.as_str(),
            fmtp_empty_name.as_str(),
            fmtp_tight.as_str(),
            fmtp_gap.as_str(),
            fmtp_extra.as_str(),
            fmtp_other.as_str(),
            ptime.as_str(),
            third_attr.as_str(),
            same_fmt.as_str(),
            two_fmtp.as_str(),
            leading_zero.as_str(),
            clock_zero.as_str(),
            before_media,
            seventh_lf.as_str(),
        ];
        for text in rejected {
            let response = call(json!({ "sdp": text }), 8).await;
            assert_invalid(&response);
            assert_eq!(response["id"], 8);
            assert_eq!(response["jsonrpc"], "2.0");
        }
    }

    fn profile(origin: &str, connection: &str) -> String {
        format!("v=0\r\n{origin}\r\ns=-\r\n{connection}\r\nt=0 0\r\nm=audio 9 RTP/AVP 96\r\n")
    }

    #[tokio::test]
    async fn rpc_sdp_accepts_one_canonical_ipv6_pair() {
        let pairs = [
            ("o=- 0 0 IN IP6 ::1", "c=IN IP6 ::1"),
            ("o=- 0 0 IN IP6 2001:db8::1", "c=IN IP6 2001:db8::1"),
            ("o=- 0 0 IN IP6 ::", "c=IN IP6 ::"),
            ("o=- 0 0 IN IP6 ff02::1", "c=IN IP6 ff02::1"),
            ("o=- 0 0 IN IP6 ::1", "c=IN IP6 2001:db8::1"),
        ];
        let mut id = 20;
        for (origin, connection) in pairs {
            let text = profile(origin, connection);
            let response = call(json!({ "sdp": &text }), id).await;
            assert_same(&response, &text, id);
            id += 1;
        }
        let loopback = profile("o=- 0 0 IN IP6 ::1", "c=IN IP6 ::1");
        for map in [
            "a=rtpmap:96 json-rpc/8000\r\n",
            "a=rtpmap:96 json-rpc/8000/2\r\n",
            "a=fmtp:96 level=0\r\n",
        ] {
            let text = format!("{loopback}{map}");
            let response = call(json!({ "sdp": &text }), id).await;
            assert_same(&response, &text, id);
            id += 1;
        }
    }

    const NINE: &str = "\
v=0\r\n\
o=- 0 0 IN IP4 127.0.0.1\r\n\
s=-\r\n\
c=IN IP4 127.0.0.1\r\n\
t=0 0\r\n\
m=audio 9 RTP/AVP 96\r\n\
a=rtpmap:96 json-rpc/8000\r\n\
m=audio 9 RTP/AVP 97\r\n\
a=rtpmap:97 opus/48000\r\n";

    #[tokio::test]
    async fn rpc_sdp_accepts_the_named_second_line() {
        let second_attr =
            format!("{GOLDEN}a=rtpmap:96 json-rpc/8000/2\r\na=fmtp:96 level=0\r\n");
        let other_fmt = GOLDEN.replacen("RTP/AVP 96", "RTP/AVP 96 97", 1);
        let both_maps = format!(
            "{other_fmt}a=rtpmap:96 json-rpc/8000\r\na=rtpmap:97 opus/48000\r\n"
        );
        let third = format!("{NINE}m=audio 9 RTP/AVP 96\r\na=rtpmap:96 json-rpc/8000\r\n");
        let savp = second_attr.replace("RTP/AVP", "RTP/SAVP");
        for (id, text) in [
            (50, second_attr),
            (51, both_maps),
            (52, other_fmt),
            (53, third),
            (54, savp),
        ] {
            let response = call(json!({ "sdp": &text }), id).await;
            assert_same(&response, &text, id);
        }
        println!("witness sdp: fmtp beside rtpmap, rtpmap 96 and 97, third m=");
    }

    #[tokio::test]
    async fn rpc_sdp_accepts_two_media_lines() {
        assert_eq!(
            NINE.as_bytes(),
            b"v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\ns=-\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\nm=audio 9 RTP/AVP 96\r\na=rtpmap:96 json-rpc/8000\r\nm=audio 9 RTP/AVP 97\r\na=rtpmap:97 opus/48000\r\n"
        );
        let response = call(json!({ "sdp": NINE }), 30).await;
        assert_same(&response, NINE, 30);
        let v6 = NINE
            .replacen("o=- 0 0 IN IP4 127.0.0.1", "o=- 0 0 IN IP6 ::1", 1)
            .replacen("c=IN IP4 127.0.0.1", "c=IN IP6 ::1", 1);
        let response = call(json!({ "sdp": &v6 }), 31).await;
        assert_same(&response, &v6, 31);
        let channels = NINE
            .replacen("json-rpc/8000\r\n", "json-rpc/8000/2\r\n", 1)
            .replacen("opus/48000\r\n", "opus/48000/2\r\n", 1);
        let response = call(json!({ "sdp": &channels }), 32).await;
        assert_same(&response, &channels, 32);
        let port_zero = NINE.replacen("m=audio 9 RTP/AVP 97", "m=audio 0 RTP/AVP 97", 1);
        let response = call(json!({ "sdp": &port_zero }), 33).await;
        assert_same(&response, &port_zero, 33);
        let port_max = NINE.replacen("m=audio 9 RTP/AVP 97", "m=audio 65535 RTP/AVP 97", 1);
        let response = call(json!({ "sdp": &port_max }), 34).await;
        assert_same(&response, &port_max, 34);
    }

    #[tokio::test]
    async fn rpc_sdp_accepts_rtp_savp_on_the_same_profile() {
        let seven = "\
v=0\r\n\
o=- 0 0 IN IP4 127.0.0.1\r\n\
s=-\r\n\
c=IN IP4 127.0.0.1\r\n\
t=0 0\r\n\
m=audio 9 RTP/SAVP 96\r\n\
a=rtpmap:96 json-rpc/8000\r\n";
        assert_eq!(
            seven.as_bytes(),
            b"v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\ns=-\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\nm=audio 9 RTP/SAVP 96\r\na=rtpmap:96 json-rpc/8000\r\n"
        );
        let response = call(json!({ "sdp": seven }), 40).await;
        assert_same(&response, seven, 40);
        let six = seven.trim_end_matches("a=rtpmap:96 json-rpc/8000\r\n");
        let response = call(json!({ "sdp": six }), 41).await;
        assert_same(&response, six, 41);
        for (id, map) in [
            (42, "a=rtpmap:96 json-rpc/8000/2\r\n"),
            (43, "a=fmtp:96 level=0\r\n"),
        ] {
            let text = format!("{six}{map}");
            let response = call(json!({ "sdp": &text }), id).await;
            assert_same(&response, &text, id);
        }
        let v6 = seven
            .replacen("o=- 0 0 IN IP4 127.0.0.1", "o=- 0 0 IN IP6 ::1", 1)
            .replacen("c=IN IP4 127.0.0.1", "c=IN IP6 ::1", 1);
        let response = call(json!({ "sdp": &v6 }), 44).await;
        assert_same(&response, &v6, 44);
        let both = NINE.replace("RTP/AVP", "RTP/SAVP");
        let response = call(json!({ "sdp": &both }), 45).await;
        assert_same(&response, &both, 45);
    }

    #[tokio::test]
    async fn rpc_sdp_rejects_other_media_protocols() {
        let six = "\
v=0\r\n\
o=- 0 0 IN IP4 127.0.0.1\r\n\
s=-\r\n\
c=IN IP4 127.0.0.1\r\n\
t=0 0\r\n\
m=audio 9 RTP/AVP 96\r\n";
        let mut rejected = Vec::new();
        for proto in ["udp", "rtp/savp", "RTP/SAVP/"] {
            rejected.push(six.replacen("RTP/AVP", proto, 1));
        }
        rejected.push(NINE.replacen("m=audio 9 RTP/AVP 96", "m=audio 9 RTP/SAVP 96", 1));
        rejected.push(NINE.replacen("m=audio 9 RTP/AVP 97", "m=audio 9 RTP/SAVP 97", 1));
        for text in &rejected {
            let response = call(json!({ "sdp": text }), 8).await;
            assert_invalid(&response);
            assert_eq!(response["id"], 8);
            assert_eq!(response["jsonrpc"], "2.0");
        }
    }

    #[tokio::test]
    async fn rpc_sdp_rejects_a_second_media_line() {
        let rtpmap_98 = NINE.replacen("a=rtpmap:97 opus/48000", "a=rtpmap:98 opus/48000", 1);
        let swapped = "\
v=0\r\n\
o=- 0 0 IN IP4 127.0.0.1\r\n\
s=-\r\n\
c=IN IP4 127.0.0.1\r\n\
t=0 0\r\n\
m=audio 9 RTP/AVP 97\r\n\
a=rtpmap:97 opus/48000\r\n\
m=audio 9 RTP/AVP 96\r\n\
a=rtpmap:96 json-rpc/8000\r\n";
        let two_96 = NINE.replacen("RTP/AVP 97", "RTP/AVP 96", 1).replacen(
            "a=rtpmap:97 opus/48000",
            "a=rtpmap:96 opus/48000",
            1,
        );
        let lone_97 = GOLDEN.replacen("RTP/AVP 96", "RTP/AVP 97", 1);
        let fmt_zero = GOLDEN.replacen("RTP/AVP 96", "RTP/AVP 96 0", 1);
        let three_fmt = GOLDEN.replacen("RTP/AVP 96", "RTP/AVP 96 97 98", 1);
        let eight = NINE.trim_end_matches("a=rtpmap:97 opus/48000\r\n");
        let fmtp = NINE.replacen("a=rtpmap:97 opus/48000", "a=fmtp:96 level=0", 1);
        let third = format!("{NINE}m=audio 9 RTP/AVP 96\r\na=rtpmap:96 json-rpc/8000\r\n");
        let fourth = format!("{third}m=audio 9 RTP/AVP 97\r\na=rtpmap:97 opus/48000\r\n");
        let savp = NINE.replacen("RTP/AVP 97", "RTP/SAVP 97", 1);
        let port_wide = NINE.replacen("m=audio 9 RTP/AVP 97", "m=audio 65536 RTP/AVP 97", 1);
        let port_zero = NINE.replacen("m=audio 9 RTP/AVP 97", "m=audio 09 RTP/AVP 97", 1);
        let mismatch = NINE.replacen("a=rtpmap:97 opus/48000", "a=rtpmap:96 opus/48000", 1);
        let rejected = [
            rtpmap_98.as_str(),
            swapped,
            two_96.as_str(),
            lone_97.as_str(),
            fmt_zero.as_str(),
            three_fmt.as_str(),
            eight,
            fmtp.as_str(),
            fourth.as_str(),
            savp.as_str(),
            port_wide.as_str(),
            port_zero.as_str(),
            mismatch.as_str(),
        ];
        for text in rejected {
            let response = call(json!({ "sdp": text }), 8).await;
            assert_invalid(&response);
            assert_eq!(response["id"], 8);
            assert_eq!(response["jsonrpc"], "2.0");
        }
    }

    #[tokio::test]
    async fn rpc_sdp_rejects_noncanonical_and_mixed_addresses() {
        let same = [
            "0:0:0:0:0:0:0:1",
            "::0001",
            "2001:0DB8::1",
            "2001:0db8::1",
            "::1%eth0",
            "::1%25eth0",
            "2001:db8::1/64",
            "::ffff:192.0.2.1",
        ];
        let mut rejected = Vec::new();
        for host in same {
            rejected.push(profile(
                &format!("o=- 0 0 IN IP6 {host}"),
                &format!("c=IN IP6 {host}"),
            ));
        }
        rejected.push(profile(
            "o=- 0 0 IN IP6 ::1",
            "c=IN IP4 127.0.0.1",
        ));
        rejected.push(profile(
            "o=- 0 0 IN IP4 127.0.0.1",
            "c=IN IP6 ::1",
        ));
        rejected.push(profile(
            "o=- 0 0 IN IP6 ::1",
            "c=IN IP6 ff00::db8:0:101/3",
        ));
        rejected.push(profile("o=- 0 0 IN ip6 ::1", "c=IN ip6 ::1"));
        rejected.push(profile("o=- 0 0 IN Ip6 ::1", "c=IN Ip6 ::1"));
        rejected.push(profile(
            "o=- 0 0 IN IP4 127.0.0.1/127",
            "c=IN IP4 127.0.0.1/127",
        ));
        rejected.push(
            "\
v=0\r\n\
o=- 0 0 IN IP6 ::1\r\n\
s=-\r\n\
c=IN IP6 ::1\r\n\
c=IN IP6 ::1\r\n\
t=0 0\r\n\
m=audio 9 RTP/AVP 96\r\n"
                .to_string(),
        );
        for text in &rejected {
            let response = call(json!({ "sdp": text }), 8).await;
            assert_invalid(&response);
            assert_eq!(response["id"], 8);
            assert_eq!(response["jsonrpc"], "2.0");
        }
    }

    const HEAD: &[&str] = &[
        "v=0",
        "o=- 0 0 IN IP4 127.0.0.1",
        "s=-",
        "c=IN IP4 127.0.0.1",
        "t=0 0",
    ];

    fn headed(tail: &[&str]) -> String {
        let mut rows = HEAD.to_vec();
        rows.extend_from_slice(tail);
        crlf(&rows)
    }

    #[tokio::test]
    async fn rpc_sdp_accepts_a_printable_username() {
        expect_same(GOLDEN, 60).await;
        let mut id = 61;
        for user in ["alice", "!", "~", "user-1"] {
            let text = GOLDEN.replacen("o=- ", &format!("o={user} "), 1);
            expect_same(&text, id).await;
            id += 1;
        }
        let spaced = GOLDEN.replacen("o=- ", "o=a b ", 1);
        let empty = GOLDEN.replacen("o=- ", "o= ", 1);
        let del = GOLDEN.replacen("o=- ", &format!("o={} ", '\u{7f}'), 1);
        let low = GOLDEN.replacen("o=- ", &format!("o={} ", '\u{1f}'), 1);
        for text in [spaced, empty, del, low] {
            expect_invalid(&text).await;
        }
        println!("witness sdp: username - and printable, space and DEL refused");
    }

    #[tokio::test]
    async fn rpc_sdp_accepts_a_session_name_with_a_space() {
        expect_same(GOLDEN, 70).await;
        let spaced = GOLDEN.replacen("s=-\r\n", "s=A session\r\n", 1);
        expect_same(&spaced, 71).await;
        expect_invalid(&GOLDEN.replacen("s=-\r\n", "s=\r\n", 1)).await;
        expect_invalid(&GOLDEN.replacen("s=-\r\n", "s=\0\r\n", 1)).await;
        expect_invalid(&GOLDEN.replacen("s=-\r\n", "s=-\r\nu=https://example.test\r\n", 1)).await;
        expect_invalid(&GOLDEN.replacen("s=-\r\n", "s=-\r\ne=a@b.test\r\n", 1)).await;
        expect_invalid(&GOLDEN.replacen("s=-\r\n", "s=-\r\np=+1\r\n", 1)).await;
        println!("witness sdp: s=- and s= with a space");
    }

    #[tokio::test]
    async fn rpc_sdp_accepts_one_information_line() {
        let before_c = crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "i=A title",
            "c=IN IP4 127.0.0.1",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
        ]);
        let before_t = crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "i=A title",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
            "c=IN IP4 127.0.0.1",
        ]);
        let media = format!("{GOLDEN}i=track one\r\n");
        let media_before_c = crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
            "i=track one",
            "c=IN IP4 127.0.0.1",
        ]);
        expect_same(&before_c, 80).await;
        expect_same(&before_t, 81).await;
        expect_same(&media, 82).await;
        expect_same(&media_before_c, 83).await;
        expect_invalid(&crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "i=A title",
            "i=other",
            "c=IN IP4 127.0.0.1",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
        ]))
        .await;
        expect_invalid(&format!("{GOLDEN}i=track one\r\ni=other\r\n")).await;
        expect_invalid(&crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "c=IN IP4 127.0.0.1",
            "i=late",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
        ]))
        .await;
        expect_invalid(&crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
            "c=IN IP4 127.0.0.1",
            "i=late",
        ]))
        .await;
        expect_invalid(&crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "i=",
            "c=IN IP4 127.0.0.1",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
        ]))
        .await;
        println!("witness sdp: one i= at session and under m=");
    }

    #[tokio::test]
    async fn rpc_sdp_accepts_one_bandwidth_line() {
        let after_c = crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "c=IN IP4 127.0.0.1",
            "b=AS:64",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
        ]);
        let after_i = crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "i=A title",
            "b=CT:128",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
            "c=IN IP4 127.0.0.1",
        ]);
        let under_m = crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
            "i=track one",
            "c=IN IP4 127.0.0.1",
            "b=AS:64",
            "k=prompt",
            "a=rtpmap:96 json-rpc/8000",
        ]);
        let under_m_with_session_c = format!("{GOLDEN}b=TIAS:128000\r\na=rtpmap:96 json-rpc/8000\r\n");
        expect_same(&after_c, 90).await;
        expect_same(&after_i, 91).await;
        expect_same(&under_m, 92).await;
        expect_same(&under_m_with_session_c, 93).await;
        expect_invalid(&crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "c=IN IP4 127.0.0.1",
            "b=AS:64",
            "b=CT:128",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
        ]))
        .await;
        expect_invalid(&format!("{GOLDEN}b=AS:64\r\nb=CT:128\r\n")).await;
        expect_invalid(&crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "c=IN IP4 127.0.0.1",
            "b=AS64",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
        ]))
        .await;
        expect_invalid(&crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "c=IN IP4 127.0.0.1",
            "b=AS:",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
        ]))
        .await;
        expect_invalid(&crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "c=IN IP4 127.0.0.1",
            "b=:64",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
        ]))
        .await;
        expect_invalid(&crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "b=AS:64",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
            "c=IN IP4 127.0.0.1",
        ]))
        .await;
        expect_invalid(&crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
            "b=AS:64",
            "c=IN IP4 127.0.0.1",
        ]))
        .await;
        println!("witness sdp: one b= at session and under m=");
    }

    #[tokio::test]
    async fn rpc_sdp_accepts_one_key_line() {
        let mut id = 100;
        for key in [
            "k=prompt",
            "k=clear:visible text",
            "k=base64:ab/+=",
            "k=uri:https://example.test/key",
        ] {
            let session = crlf(&[
                "v=0",
                "o=- 0 0 IN IP4 127.0.0.1",
                "s=-",
                "c=IN IP4 127.0.0.1",
                "t=0 0",
                key,
                "m=audio 9 RTP/AVP 96",
            ]);
            expect_same(&session, id).await;
            id += 1;
            let media = format!("{GOLDEN}{key}\r\na=rtpmap:96 json-rpc/8000\r\n");
            expect_same(&media, id).await;
            id += 1;
        }
        let after_zone = crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "c=IN IP4 127.0.0.1",
            "t=0 0",
            "r=7d 1h 0",
            "z=28800 -1h",
            "k=prompt",
            "m=audio 9 RTP/AVP 96",
        ]);
        expect_same(&after_zone, id).await;
        for key in [
            "k=unknown:x",
            "k=clear:",
            "k=base64:",
            "k=uri:",
            "k=uri:https://example.test/a b",
            "k=",
            "k=prompt:extra",
            "k=base64:*",
        ] {
            let text = crlf(&[
                "v=0",
                "o=- 0 0 IN IP4 127.0.0.1",
                "s=-",
                "c=IN IP4 127.0.0.1",
                "t=0 0",
                key,
                "m=audio 9 RTP/AVP 96",
            ]);
            expect_invalid(&text).await;
        }
        expect_invalid(&crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "c=IN IP4 127.0.0.1",
            "t=0 0",
            "k=prompt",
            "k=clear:visible",
            "m=audio 9 RTP/AVP 96",
        ]))
        .await;
        expect_invalid(&format!("{GOLDEN}k=prompt\r\nk=clear:visible\r\n")).await;
        println!("witness sdp: four k= forms, packet untouched");
    }

    #[tokio::test]
    async fn rpc_sdp_accepts_one_repeat_and_one_zone() {
        let repeat = headed(&["r=7d 1h 0 25h", "m=audio 9 RTP/AVP 96"]);
        let plain = headed(&["r=604800 3600 0", "m=audio 9 RTP/AVP 96"]);
        let zone = headed(&["z=28800 -1h", "m=audio 9 RTP/AVP 96"]);
        let zone_plain = headed(&["z=0 0", "m=audio 9 RTP/AVP 96"]);
        let both = headed(&["r=7d 1h 0", "z=28800 -1h", "m=audio 9 RTP/AVP 96"]);
        let two_pairs = headed(&["z=28800 -1h 3600 0", "m=audio 9 RTP/AVP 96"]);
        let mut id = 120;
        for text in [&repeat, &plain, &zone, &zone_plain, &both, &two_pairs] {
            expect_same(text, id).await;
            id += 1;
        }
        let full = crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "i=one",
            "c=IN IP4 127.0.0.1",
            "b=AS:64",
            "t=0 0",
            "r=7d 1h 0",
            "z=28800 -1h",
            "k=prompt",
            "m=audio 9 RTP/AVP 96",
            "i=two",
            "b=CT:128",
            "a=rtpmap:96 json-rpc/8000",
        ]);
        assert_eq!(full.bytes().filter(|byte| *byte == b'\r').count(), 14);
        expect_same(&full, id).await;
        let fifteenth = format!("{full}a=fmtp:96 level=0\r\n");
        assert_eq!(fifteenth.bytes().filter(|byte| *byte == b'\r').count(), 15);
        expect_invalid(&fifteenth).await;
        expect_invalid(&headed(&[
            "r=7d 1h 0",
            "r=1 2 3",
            "m=audio 9 RTP/AVP 96",
        ]))
        .await;
        expect_invalid(&headed(&["z=0 0", "r=7d 1h 0", "m=audio 9 RTP/AVP 96"])).await;
        expect_invalid(&format!("{GOLDEN}r=7d 1h 0\r\n")).await;
        expect_invalid(&headed(&["r=1 2", "m=audio 9 RTP/AVP 96"])).await;
        expect_invalid(&headed(&["r=01 1 1", "m=audio 9 RTP/AVP 96"])).await;
        expect_invalid(&headed(&[
            "z=0 0",
            "z=3600 -1h",
            "m=audio 9 RTP/AVP 96",
        ]))
        .await;
        expect_invalid(&headed(&["k=prompt", "z=0 0", "m=audio 9 RTP/AVP 96"])).await;
        expect_invalid(&format!("{GOLDEN}z=0 0\r\n")).await;
        expect_invalid(&headed(&["z=28800s -1h", "m=audio 9 RTP/AVP 96"])).await;
        expect_invalid(&headed(&["z=28800", "m=audio 9 RTP/AVP 96"])).await;
        expect_invalid(&headed(&["z=-1 0", "m=audio 9 RTP/AVP 96"])).await;
        println!("witness sdp: r= after t=, z= after t= and after r=, 15th CR refused");
    }

    #[tokio::test]
    async fn rpc_sdp_accepts_a_connection_under_every_media_line() {
        let one = crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
            "c=IN IP4 192.0.2.1",
        ]);
        let two = crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
            "c=IN IP4 127.0.0.1",
            "a=rtpmap:96 json-rpc/8000",
            "m=audio 9 RTP/AVP 97",
            "c=IN IP4 192.0.2.1",
            "a=rtpmap:97 opus/48000",
        ]);
        let v6 = crlf(&[
            "v=0",
            "o=- 0 0 IN IP6 ::1",
            "s=-",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
            "c=IN IP6 2001:db8::1",
            "a=rtpmap:96 json-rpc/8000",
            "m=audio 9 RTP/AVP 97",
            "c=IN IP6 ::1",
            "a=rtpmap:97 opus/48000",
        ]);
        expect_same(&one, 140).await;
        expect_same(&two, 141).await;
        expect_same(&v6, 142).await;
        expect_same(GOLDEN, 143).await;
        expect_invalid(&format!("{GOLDEN}c=IN IP4 127.0.0.1\r\n")).await;
        expect_invalid(&crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
            "c=IN IP4 127.0.0.1",
            "c=IN IP4 192.0.2.1",
        ]))
        .await;
        expect_invalid(&crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
            "a=rtpmap:96 json-rpc/8000",
        ]))
        .await;
        expect_invalid(&crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
            "c=IN IP4 127.0.0.1",
            "a=rtpmap:96 json-rpc/8000",
            "m=audio 9 RTP/AVP 97",
            "a=rtpmap:97 opus/48000",
        ]))
        .await;
        expect_invalid(&crlf(&[
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "t=0 0",
            "m=audio 9 RTP/AVP 96",
            "c=IN IP6 ::1",
        ]))
        .await;
        println!("witness sdp: session c= and c= under every m=");
    }

    #[tokio::test]
    async fn rpc_sdp_accepts_video_fmt_and_feedback_protocols() {
        let video = GOLDEN.replacen("m=audio", "m=video", 1);
        let second = NINE.replacen("m=audio 9 RTP/AVP 97", "m=video 9 RTP/AVP 97", 1);
        let both_video = NINE.replace("m=audio", "m=video");
        let zero = GOLDEN.replacen("RTP/AVP 96", "RTP/AVP 0", 1);
        let zero_map = format!("{zero}a=rtpmap:0 json-rpc/8000\r\n");
        let wide = GOLDEN.replacen("RTP/AVP 96", "RTP/AVP 127", 1);
        let wide_map = format!("{wide}a=rtpmap:127 opus/48000/2\r\n");
        let mid = GOLDEN.replacen("RTP/AVP 96", "RTP/AVP 98", 1);
        let mid_map = format!("{mid}a=rtpmap:98 json-rpc/8000\r\n");
        let mut id = 150;
        for text in [
            video,
            second,
            both_video,
            zero.clone(),
            zero_map,
            wide,
            wide_map,
            mid,
            mid_map,
        ] {
            expect_same(&text, id).await;
            id += 1;
        }
        for proto in ["RTP/AVPF", "RTP/SAVPF"] {
            let six = GOLDEN.replace("RTP/AVP", proto);
            expect_same(&six, id).await;
            id += 1;
            let nine = NINE.replace("RTP/AVP", proto);
            expect_same(&nine, id).await;
            id += 1;
        }
        let names = ["RTP/AVP", "RTP/SAVP", "RTP/AVPF", "RTP/SAVPF"];
        for first in names {
            for second_name in names {
                if first == second_name {
                    continue;
                }
                let text = NINE
                    .replacen("m=audio 9 RTP/AVP 96", &format!("m=audio 9 {first} 96"), 1)
                    .replacen("m=audio 9 RTP/AVP 97", &format!("m=audio 9 {second_name} 97"), 1);
                expect_invalid(&text).await;
            }
        }
        expect_invalid(&GOLDEN.replacen("RTP/AVP 96", "RTP/AVP 128", 1)).await;
        expect_invalid(&GOLDEN.replacen("RTP/AVP 96", "RTP/AVP 00", 1)).await;
        expect_invalid(&format!("{zero}a=rtpmap:97 json-rpc/8000\r\n")).await;
        expect_invalid(&format!("{zero}a=fmtp:96 level=0\r\n")).await;
        expect_invalid(&GOLDEN.replacen("m=audio", "m= ", 1)).await;
        let second_zero = NINE
            .replacen("RTP/AVP 97", "RTP/AVP 0", 1)
            .replacen("a=rtpmap:97", "a=rtpmap:0", 1);
        expect_invalid(&second_zero).await;
        let third_zero = format!("{NINE}m=audio 9 RTP/AVP 0\r\na=rtpmap:0 json-rpc/8000\r\n");
        expect_invalid(&third_zero).await;
        println!("witness sdp: video, fmt 0 and 127, AVPF and SAVPF, mixed pair refused");
    }

    #[tokio::test]
    async fn rpc_sdp_rejects_params() {
        let server = RpcServer::new();
        let bodies: [&[u8]; 6] = [
            br#"{"jsonrpc":"2.0","id":1,"method":"rpc.sdp","params":{}}"#,
            br#"{"jsonrpc":"2.0","id":2,"method":"rpc.sdp","params":{"sdp":1}}"#,
            br#"{"jsonrpc":"2.0","id":3,"method":"rpc.sdp","params":{"sdp":"v=0","extra":true}}"#,
            br#"{"jsonrpc":"2.0","id":4,"method":"rpc.sdp","params":[]}"#,
            br#"{"jsonrpc":"2.0","id":5,"method":"rpc.sdp","params":null}"#,
            br#"{"jsonrpc":"2.0","id":6,"method":"rpc.sdp"}"#,
        ];
        for body in bodies {
            let response: Value =
                serde_json::from_slice(&server.handle_bytes(body).await.unwrap()).unwrap();
            assert_invalid(&response);
        }
    }

    #[tokio::test]
    async fn rpc_sdp_notification_has_no_response() {
        let server = RpcServer::new();
        let body = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "method": "rpc.sdp",
            "params": { "sdp": GOLDEN },
        }))
        .unwrap();
        assert!(server.handle_bytes(&body).await.is_none());
    }

    #[test]
    fn rpc_sdp_name_description_register_and_alias() {
        let server = RpcServer::new();
        assert!(server.contains_method("rpc.sdp"));
        let names = server.method_names();
        assert!(names.windows(2).all(|pair| pair[0] <= pair[1]));
        assert!(names.iter().any(|name| name == "rpc.sdp"));

        let described = server
            .method_descriptions()
            .into_iter()
            .find(|item| item["name"] == "rpc.sdp")
            .unwrap();
        assert_eq!(described.as_object().unwrap().len(), 1);
        assert!(described.get("params_schema").is_none());
        assert!(described.get("example_request").is_none());

        let reserved = server
            .register("rpc.sdp", |_| async { Ok(Value::Null) })
            .unwrap_err();
        assert_eq!(reserved, RegistrationError::ReservedMethod);
        let unknown = server.alias("rpc.sdp", "talk").unwrap_err();
        assert_eq!(unknown, RegistrationError::UnknownMethod);
        assert!(!server.method_names().iter().any(|name| name == "talk"));
    }
}
