//! Six-line SDP profile for `rpc.sdp`, or those six lines and one `a=rtpmap`
//! or one `a=fmtp`.
//!
//! A success returns the same string. The profile refuses a lone LF, a leading
//! zero, and a `c=` line that is not at session level. `a=rtpmap` may carry
//! one channels count from 1. `a=fmtp` is one `<token>=<token>`. The `o=` and
//! `c=` pair is `IP4` or one canonical `IP6` address, without a zone or a prefix.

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

/// Exactly `v=`, `o=`, `s=`, `c=`, `t=`, `m=`, each ending in CRLF.
/// A seventh record, when present, is one `a=rtpmap` or one `a=fmtp`
/// immediately after `m=`.
fn accepted(text: &str) -> bool {
    let Some(lines) = crlf_lines(text) else {
        return false;
    };
    let Some(origin_addr) = origin(lines[1]) else {
        return false;
    };
    let Some(connection_addr) = connection(lines[3]) else {
        return false;
    };
    if origin_addr != connection_addr {
        return false;
    }
    let six = version(lines[0]) && lines[2] == "s=-" && timing(lines[4]) && media(lines[5]);
    if !six {
        return false;
    }
    lines.len() == 6 || rtpmap(lines[6]) || fmtp(lines[6])
}

/// Six or seven CRLF records and nothing after the last one. A bare LF or CR fails.
fn crlf_lines(text: &str) -> Option<Vec<&str>> {
    let bytes = text.as_bytes();
    if bytes.is_empty() {
        return None;
    }
    let mut lines = Vec::with_capacity(7);
    let mut start = 0;
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'\n' => return None,
            b'\r' => {
                if bytes.get(index + 1) != Some(&b'\n') || lines.len() == 7 {
                    return None;
                }
                lines.push(text.get(start..index)?);
                index += 2;
                start = index;
            }
            _ => index += 1,
        }
    }
    if start != bytes.len() || (lines.len() != 6 && lines.len() != 7) {
        return None;
    }
    Some(lines)
}

/// `a=rtpmap:96 <token>/<clock>` or `a=rtpmap:96 <token>/<clock>/<channels>`.
///
/// One space after `96`. No space around `/`. `token` is one or more RFC 8866
/// §9 `token-char`. `clock` and `channels` are canonical decimals from 1 that
/// fit in `u64`. A second slash, an empty segment, `0`, and a leading zero
/// are refused. The form without channels stays accepted.
fn rtpmap(line: &str) -> bool {
    let Some(rest) = line.strip_prefix("a=rtpmap:96 ") else {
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
    if user != "-"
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

fn media(line: &str) -> bool {
    let Some(rest) = line.strip_prefix("m=") else {
        return false;
    };
    let Some([kind, port, protocol, format]) = fields(rest) else {
        return false;
    };
    kind == "audio"
        && canonical_u64(port).is_some_and(|value| value <= 65_535)
        && protocol == "RTP/AVP"
        && format == "96"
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
        let format = GOLDEN.replacen("RTP/AVP 96", "RTP/AVP 0", 1);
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
        let both = format!("{GOLDEN}a=rtpmap:96 json-rpc/8000/2\r\na=fmtp:96 level=0\r\n");
        let leading_zero = format!("{GOLDEN}a=rtpmap:96 json-rpc/08000\r\n");
        let clock_zero = format!("{GOLDEN}a=rtpmap:96 json-rpc/0\r\n");
        let two = format!("{GOLDEN}a=rtpmap:96 json-rpc/8000\r\na=rtpmap:96 opus/48000\r\n");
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
            format.as_str(),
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
            both.as_str(),
            leading_zero.as_str(),
            clock_zero.as_str(),
            two.as_str(),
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
o=- 0 0 IN IP4 127.0.0.1\r\n\
s=-\r\n\
t=0 0\r\n\
m=audio 9 RTP/AVP 96\r\n\
c=IN IP4 127.0.0.1\r\n"
                .to_string(),
        );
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
