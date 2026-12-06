//! Six-line SDP profile for `rpc.sdp`.
//!
//! A success returns the same string. The profile refuses a lone LF, a leading
//! zero, and a `c=` line that is not at session level.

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
fn accepted(text: &str) -> bool {
    let Some(lines) = crlf_lines(text) else {
        return false;
    };
    version(lines[0])
        && origin(lines[1])
        && lines[2] == "s=-"
        && connection(lines[3])
        && timing(lines[4])
        && media(lines[5])
}

/// Six CRLF records and nothing after the last one. A bare LF or CR fails.
fn crlf_lines(text: &str) -> Option<[&str; 6]> {
    let bytes = text.as_bytes();
    if bytes.is_empty() {
        return None;
    }
    let mut lines = [""; 6];
    let mut count = 0;
    let mut start = 0;
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'\n' => return None,
            b'\r' => {
                if bytes.get(index + 1) != Some(&b'\n') || count == 6 {
                    return None;
                }
                lines[count] = text.get(start..index)?;
                count += 1;
                index += 2;
                start = index;
            }
            _ => index += 1,
        }
    }
    if start != bytes.len() || count != 6 {
        return None;
    }
    Some(lines)
}

fn version(line: &str) -> bool {
    line == "v=0"
}

fn origin(line: &str) -> bool {
    let Some(rest) = line.strip_prefix("o=") else {
        return false;
    };
    let Some([user, session, version, net, address, host]) = fields(rest) else {
        return false;
    };
    user == "-"
        && canonical_u64(session).is_some()
        && canonical_u64(version).is_some()
        && net == "IN"
        && address == "IP4"
        && ipv4(host)
}

fn connection(line: &str) -> bool {
    let Some(rest) = line.strip_prefix("c=") else {
        return false;
    };
    let Some([net, address, host]) = fields(rest) else {
        return false;
    };
    net == "IN" && address == "IP4" && ipv4(host)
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
        ];
        for text in rejected {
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
