#![cfg(feature = "http1")]

use std::{net::Ipv4Addr, sync::Arc, time::Duration};

use json_rpc_server::{JsonRpcProtocol, RpcServer};
use jsonrpsee::{core::client::ClientT, http_client::HttpClientBuilder, rpc_params};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

#[tokio::test]
async fn jsonrpc_normative_response_shapes_and_notification_rules() {
    let rpc = ArcServer::new();
    for (request, expected_code, expected_id) in [
        ("{", -32700, Value::Null),
        ("[]", -32600, Value::Null),
        ("true", -32600, Value::Null),
        (r#"{"jsonrpc":"1.0","method":"echo"}"#, -32600, Value::Null),
        (
            r#"{"jsonrpc":"2.0","method":"missing","id":"x"}"#,
            -32601,
            json!("x"),
        ),
        (
            r#"{"jsonrpc":"2.0","method":"echo","id":[]}"#,
            -32600,
            Value::Null,
        ),
    ] {
        let bytes = rpc
            .protocol
            .handle_message(request.as_bytes())
            .await
            .unwrap();
        let response: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(response["jsonrpc"], "2.0", "{request}");
        assert_eq!(response["id"], expected_id, "{request}");
        assert_eq!(response["error"]["code"], expected_code, "{request}");
        assert!(response["error"]["message"].is_string(), "{request}");
        assert!(
            !response.as_object().unwrap().contains_key("result"),
            "{request}"
        );
    }

    for id in [json!(null), json!("rpc-1"), json!(7), json!(-7), json!(1.5)] {
        let request = json!({"jsonrpc": "2.0", "method": "echo", "params": [42], "id": id});
        let bytes = rpc
            .protocol
            .handle_message(&serde_json::to_vec(&request).unwrap())
            .await
            .unwrap();
        let response: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            response,
            json!({"jsonrpc": "2.0", "result": [42], "id": id})
        );
    }

    for request in [
        json!({"jsonrpc": "2.0", "method": "missing"}),
        json!([
            {"jsonrpc": "2.0", "method": "echo", "params": [1]},
            {"jsonrpc": "2.0", "method": "missing"}
        ]),
    ] {
        assert!(
            rpc.protocol
                .handle_message(&serde_json::to_vec(&request).unwrap())
                .await
                .is_none()
        );
    }
}

#[tokio::test]
async fn jsonrpc_mixed_batch_correlates_by_id_and_omits_notifications() {
    let rpc = ArcServer::new();
    let request = json!([
        {"jsonrpc": "2.0", "method": "echo", "params": [42], "id": "first"},
        {"jsonrpc": "2.0", "method": "echo"},
        {"jsonrpc": "2.0", "method": "missing", "id": 2},
        1
    ]);
    let bytes = rpc
        .protocol
        .handle_message(&serde_json::to_vec(&request).unwrap())
        .await
        .unwrap();
    let response: Value = serde_json::from_slice(&bytes).unwrap();
    let responses = response.as_array().unwrap();
    assert_eq!(responses.len(), 3);
    let success = responses.iter().find(|item| item["id"] == "first").unwrap();
    assert_eq!(
        success,
        &json!({"jsonrpc": "2.0", "result": [42], "id": "first"})
    );
    let missing = responses.iter().find(|item| item["id"] == 2).unwrap();
    assert_eq!(missing["error"]["code"], -32601);
    let invalid = responses.iter().find(|item| item["id"].is_null()).unwrap();
    assert_eq!(invalid["error"]["code"], -32600);
}

#[tokio::test]
async fn external_jsonrpsee_client_interops_with_our_server() {
    let rpc = ArcServer::new();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let protocol = Arc::clone(&rpc.protocol);
    let running = tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                break;
            };
            let protocol = Arc::clone(&protocol);
            tokio::spawn(async move {
                let _ = serve_one(socket, protocol.as_ref()).await;
            });
        }
    });

    let client = HttpClientBuilder::default()
        .request_timeout(Duration::from_secs(3))
        .build(format!("http://{address}"))
        .unwrap();
    let value: Value = client
        .request("echo", rpc_params![json!({"value": 11})])
        .await
        .unwrap();
    assert_eq!(value, json!([{"value": 11}]));

    let body = serde_json::to_vec(&json!({
        "jsonrpc": "2.0",
        "method": "echo",
        "params": {"value": 7},
        "id": 1
    }))
    .unwrap();
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    let response = http
        .post(format!("http://{address}/"))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    let value: Value = response.json().await.unwrap();
    assert_eq!(value["result"], json!({"value": 7}));

    let notification = http
        .post(format!("http://{address}/"))
        .json(&json!({"jsonrpc": "2.0", "method": "echo", "params": [9]}))
        .send()
        .await
        .unwrap();
    assert_eq!(notification.status(), reqwest::StatusCode::NO_CONTENT);
    assert!(notification.bytes().await.unwrap().is_empty());

    let batch: Value = http
        .post(format!("http://{address}/"))
        .json(&json!([
            {"jsonrpc": "2.0", "method": "echo", "params": [1], "id": "a"},
            {"jsonrpc": "2.0", "method": "missing", "id": "b"},
            {"jsonrpc": "2.0", "method": "echo"}
        ]))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let responses = batch.as_array().unwrap();
    assert_eq!(responses.len(), 2);
    assert_eq!(
        responses.iter().find(|item| item["id"] == "a").unwrap()["result"],
        json!([1])
    );
    assert_eq!(
        responses.iter().find(|item| item["id"] == "b").unwrap()["error"]["code"],
        -32601
    );

    running.abort();
}

#[tokio::test]
async fn jsonrpsee_v2_stays_v2_when_dialect_3_is_enabled() {
    let rpc = Arc::new(
        RpcServer::builder()
            .register("echo", |params| async move { Ok(params) })
            .unwrap()
            .build(),
    );
    rpc.enable_dialect_3();
    let seen = Arc::new(std::sync::Mutex::new(Seen {
        request: Vec::new(),
        response: Vec::new(),
    }));
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let protocol: Arc<dyn JsonRpcProtocol> = rpc;
    let running = tokio::spawn({
        let seen = Arc::clone(&seen);
        async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    break;
                };
                let protocol = Arc::clone(&protocol);
                let seen = Arc::clone(&seen);
                tokio::spawn(async move {
                    let _ = serve_seen(socket, protocol.as_ref(), &seen).await;
                });
            }
        }
    });

    let client = HttpClientBuilder::default()
        .request_timeout(Duration::from_secs(3))
        .build(format!("http://{address}"))
        .unwrap();
    let value: Value = client
        .request("echo", rpc_params![json!({"value": 11})])
        .await
        .unwrap();
    assert_eq!(value, json!([{"value": 11}]));

    let seen = seen.lock().unwrap_or_else(|poison| poison.into_inner());
    let request: Value = serde_json::from_slice(&seen.request).unwrap();
    assert_eq!(request["jsonrpc"], "2.0");
    let response: Value = serde_json::from_slice(&seen.response).unwrap();
    assert_eq!(response["jsonrpc"], "2.0");
    assert_eq!(response["result"], json!([{"value": 11}]));

    running.abort();
}

struct Seen {
    request: Vec<u8>,
    response: Vec<u8>,
}

struct ArcServer {
    protocol: Arc<dyn JsonRpcProtocol>,
}

impl ArcServer {
    fn new() -> Self {
        let rpc = Arc::new(
            RpcServer::builder()
                .register("echo", |params| async move { Ok(params) })
                .unwrap()
                .build(),
        );
        Self { protocol: rpc }
    }
}

async fn serve_one(mut socket: TcpStream, protocol: &dyn JsonRpcProtocol) -> std::io::Result<()> {
    let mut buffer = Vec::new();
    let mut chunk = [0; 4096];
    let header_end = loop {
        let read = socket.read(&mut chunk).await?;
        if read == 0 {
            return Ok(());
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(end) = find_header_end(&buffer) {
            break end;
        }
        if buffer.len() > 64 * 1024 {
            return Ok(());
        }
    };
    let header = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
    let length = content_length(&header);
    while buffer.len() < header_end + length {
        let read = socket.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    let body = &buffer[header_end..header_end + length.min(buffer.len() - header_end)];
    let response = protocol.handle_message(body).await;
    let bytes = match response {
        None => http_response(204, "No Content", b"", false),
        Some(body) => http_response(200, "OK", &body, true),
    };
    socket.write_all(&bytes).await?;
    Ok(())
}

async fn serve_seen(
    mut socket: TcpStream,
    protocol: &dyn JsonRpcProtocol,
    seen: &std::sync::Mutex<Seen>,
) -> std::io::Result<()> {
    let mut buffer = Vec::new();
    let mut chunk = [0; 4096];
    let header_end = loop {
        let read = socket.read(&mut chunk).await?;
        if read == 0 {
            return Ok(());
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(end) = find_header_end(&buffer) {
            break end;
        }
        if buffer.len() > 64 * 1024 {
            return Ok(());
        }
    };
    let header = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
    let length = content_length(&header);
    while buffer.len() < header_end + length {
        let read = socket.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    let body = &buffer[header_end..header_end + length.min(buffer.len() - header_end)];
    let response = protocol.handle_message(body).await;
    let bytes = match &response {
        None => http_response(204, "No Content", b"", false),
        Some(body) => http_response(200, "OK", body, true),
    };
    {
        let mut seen = seen.lock().unwrap_or_else(|poison| poison.into_inner());
        seen.request = body.to_vec();
        if let Some(body) = &response {
            seen.response = body.to_vec();
        }
    }
    socket.write_all(&bytes).await?;
    Ok(())
}

fn find_header_end(buffer: &[u8]) -> Option<usize> {
    buffer
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|index| index + 4)
}

fn content_length(header: &str) -> usize {
    header
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if name.eq_ignore_ascii_case("content-length") {
                value.trim().parse().ok()
            } else {
                None
            }
        })
        .unwrap_or(0)
}

fn http_response(status: u16, reason: &str, body: &[u8], json_type: bool) -> Vec<u8> {
    let mut head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    if json_type {
        head.push_str("Content-Type: application/json\r\n");
    }
    head.push_str("\r\n");
    let mut out = head.into_bytes();
    out.extend_from_slice(body);
    out
}
