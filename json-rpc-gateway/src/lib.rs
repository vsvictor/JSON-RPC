//! Gateway frame adapter.
//!
//! [`ControlClient`] sends one JSON document per command on an injected
//! [`RpcClientTransport`]. A new client writes notification `"4.0"`.
//! [`ControlClient::stay_dialect_2`] writes `"2.0"` after that call.
//! [`ControlTcp`] opens that transport with Tokio to `GATEWAY_CONTROL_ADDR`.

use std::{ffi::OsString, time::Duration};

use bytes::Bytes;
use json_rpc_callback::encode_notification_with_dialect;
use json_rpc_transport::{ClientTransportFuture, RpcClientTransport, TransportError};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

const COMMAND_DEADLINE: Duration = Duration::from_secs(5);
const MAX_RESPONSE_BYTES: usize = 64 * 1024;

/// Control-plane failure.
#[derive(Debug)]
pub enum ControlError {
    /// The notification codec rejected the dialect, method, or params.
    InvalidMessage(String),
    /// The transport failed, timed out, or returned a document this client cannot use.
    Control(String),
    /// The peer answered `{"success":false,"error":"..."}`.
    Rejected(String),
}

impl std::fmt::Display for ControlError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidMessage(reason) => formatter.write_str(reason),
            Self::Control(reason) => write!(formatter, "control plane error: {reason}"),
            Self::Rejected(reason) => {
                write!(formatter, "control plane rejected command: {reason}")
            }
        }
    }
}

impl std::error::Error for ControlError {}

/// TCP dialer for the gateway control plane.
///
/// The address comes from [`ControlClient::from_env`]. Each
/// [`RpcClientTransport::send`] opens a new [`TcpStream`], writes the document
/// and one `\n`, and reads one response line. There is no `JRPC-GW` frame.
pub struct ControlTcp {
    address: String,
}

impl RpcClientTransport for ControlTcp {
    fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
        Box::pin(async move { exchange(&self.address, message).await })
    }
}

async fn exchange(address: &str, message: Bytes) -> Result<Option<Bytes>, TransportError> {
    let mut stream = TcpStream::connect(address).await.map_err(io_transport)?;
    stream.write_all(&message).await.map_err(io_transport)?;
    stream.write_all(b"\n").await.map_err(io_transport)?;
    stream.flush().await.map_err(io_transport)?;
    read_response_line(&mut stream).await
}

fn io_transport(error: std::io::Error) -> TransportError {
    TransportError::new(error.to_string())
}

/// Read one line of at most 64 KiB plus the delimiter byte.
///
/// An empty read at end of stream is `None`. The newline itself is not part
/// of the buffer `command` parses.
async fn read_response_line(stream: &mut TcpStream) -> Result<Option<Bytes>, TransportError> {
    let mut line = Vec::new();
    let mut byte = [0_u8; 1];
    let limit = MAX_RESPONSE_BYTES.saturating_add(1);
    loop {
        if line.len() == limit {
            return Ok(Some(Bytes::from(line)));
        }
        match stream.read(&mut byte).await {
            Ok(0) => {
                if line.is_empty() {
                    return Ok(None);
                }
                return Ok(Some(Bytes::from(line)));
            }
            Ok(_) => {
                if byte[0] == b'\n' {
                    return Ok(Some(Bytes::from(line)));
                }
                line.push(byte[0]);
            }
            Err(error) => return Err(io_transport(error)),
        }
    }
}

/// Client of the gateway control plane.
///
/// `T` is an [`RpcClientTransport`]. This type does not open a socket itself.
/// [`ControlTcp`] connects on [`RpcClientTransport::send`]. One command is one
/// document passed to `send`. Framing stays with `T`.
pub struct ControlClient<T> {
    transport: T,
    dialect: &'static str,
}

impl<T> ControlClient<T>
where
    T: RpcClientTransport,
{
    /// `transport` is used as given. Notifications use `"4.0"`.
    pub fn new(transport: T) -> Self {
        Self {
            transport,
            dialect: json_rpc_core::VERSION_4,
        }
    }

    /// Later notifications use `"2.0"`.
    pub fn stay_dialect_2(&mut self) -> &mut Self {
        self.dialect = json_rpc_core::VERSION;
        self
    }

    /// Bind `connection_id` to `client_id`.
    ///
    /// The document is `{"action":"register_client","connection_id","client_id"}`.
    ///
    /// # Errors
    ///
    /// [`ControlError::Control`] when the exchange fails, times out, or exceeds 64 KiB.
    /// [`ControlError::Rejected`] when the peer reports `success: false`.
    pub async fn register_client(
        &self,
        connection_id: &str,
        client_id: &str,
    ) -> Result<(), ControlError> {
        self.command(json!({
            "action": "register_client",
            "connection_id": connection_id,
            "client_id": client_id,
        }))
        .await
    }

    /// Deliver one callback notification to `client_id`.
    ///
    /// `payload` is the text from [`encode_notification_with_dialect`]. The document is
    /// `{"action":"push_unicast","client_id","payload"}`.
    ///
    /// # Errors
    ///
    /// [`ControlError::InvalidMessage`] when the notification cannot be encoded.
    /// [`ControlError::Control`] when the exchange fails, times out, or exceeds 64 KiB.
    /// [`ControlError::Rejected`] when the peer reports `success: false`.
    pub async fn notify_client(
        &self,
        client_id: &str,
        method: &str,
        params: Option<Value>,
    ) -> Result<(), ControlError> {
        let payload = encode_notification_with_dialect(self.dialect, method, params)
            .map_err(|error| ControlError::InvalidMessage(error.to_string()))?;
        self.command(json!({
            "action": "push_unicast",
            "client_id": client_id,
            "payload": payload,
        }))
        .await
    }

    async fn command(&self, command: Value) -> Result<(), ControlError> {
        let bytes = serde_json::to_vec(&command)
            .map_err(|error| ControlError::Control(error.to_string()))?;
        let send: ClientTransportFuture<'_> = self.transport.send(Bytes::from(bytes));
        let response = match tokio::time::timeout(COMMAND_DEADLINE, send).await {
            Ok(Ok(Some(body))) => body,
            Ok(Ok(None)) => {
                return Err(ControlError::Control(
                    "server did not return a response".to_owned(),
                ));
            }
            Ok(Err(error)) => return Err(ControlError::Control(error.to_string())),
            Err(_) => return Err(ControlError::Control("timed out".to_owned())),
        };
        if response.len() > MAX_RESPONSE_BYTES {
            return Err(ControlError::Control("response exceeds 64 KiB".to_owned()));
        }
        let value: Value = serde_json::from_slice(&response)
            .map_err(|error| ControlError::Control(error.to_string()))?;
        if value.get("success").and_then(Value::as_bool) == Some(true) {
            Ok(())
        } else {
            Err(ControlError::Rejected(
                value
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
                    .to_owned(),
            ))
        }
    }
}

impl ControlClient<ControlTcp> {
    /// Read `GATEWAY_CONTROL_ADDR` and keep the trimmed address.
    ///
    /// A missing value, non-Unicode text, an empty string, and whitespace
    /// return [`ControlError::Control`] with reason
    /// `GATEWAY_CONTROL_ADDR is required`. This does not open a socket.
    ///
    /// # Errors
    ///
    /// [`ControlError::Control`] when the variable cannot be used.
    pub fn from_env() -> Result<Self, ControlError> {
        let address = require_control_addr(std::env::var_os("GATEWAY_CONTROL_ADDR"))?;
        Ok(Self::new(ControlTcp { address }))
    }
}

fn require_control_addr(value: Option<OsString>) -> Result<String, ControlError> {
    let Some(raw) = value else {
        return Err(control_addr_required());
    };
    let Ok(text) = raw.into_string() else {
        return Err(control_addr_required());
    };
    let address = text.trim();
    if address.is_empty() {
        return Err(control_addr_required());
    }
    Ok(address.to_owned())
}

fn control_addr_required() -> ControlError {
    ControlError::Control("GATEWAY_CONTROL_ADDR is required".to_owned())
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        ffi::OsString,
        sync::{Arc, Mutex},
    };

    use bytes::Bytes;
    use json_rpc_callback::encode_notification;
    use json_rpc_transport::{ClientTransportFuture, RpcClientTransport, TransportError};
    use serde_json::{Value, json};

    use super::*;

    struct Memory {
        sent: Mutex<Vec<Bytes>>,
        replies: Mutex<VecDeque<Result<Option<Bytes>, TransportError>>>,
    }

    impl Memory {
        fn new(replies: Vec<Result<Option<Bytes>, TransportError>>) -> Self {
            Self {
                sent: Mutex::new(Vec::new()),
                replies: Mutex::new(replies.into()),
            }
        }

        fn sent(&self) -> Vec<Bytes> {
            self.sent
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .clone()
        }
    }

    impl RpcClientTransport for Memory {
        fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
            self.sent
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .push(message);
            let reply = self
                .replies
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .pop_front()
                .unwrap_or_else(|| Ok(None));
            Box::pin(async move { reply })
        }
    }

    fn ok_body() -> Result<Option<Bytes>, TransportError> {
        Ok(Some(Bytes::from_static(br#"{"success":true}"#)))
    }

    #[tokio::test]
    async fn control_sends_register_and_push_commands() {
        let memory = Arc::new(Memory::new(vec![ok_body(), ok_body()]));
        let control = ControlClient::new(Arc::clone(&memory));
        control.register_client("conn-1", "user-1").await.unwrap();
        control
            .notify_client("user-1", "auth.passwordResetToken", Some(json!({"t": "x"})))
            .await
            .unwrap();
        let sent = memory.sent();
        assert_eq!(sent.len(), 2);
        assert!(sent.iter().all(|bytes| !bytes.contains(&b'\n')));
        let register: Value = serde_json::from_slice(&sent[0]).unwrap();
        assert_eq!(register["action"], "register_client");
        assert_eq!(register["connection_id"], "conn-1");
        assert_eq!(register["client_id"], "user-1");
        assert!(register.get("jsonrpc").is_none());
        let push: Value = serde_json::from_slice(&sent[1]).unwrap();
        assert_eq!(push["action"], "push_unicast");
        assert_eq!(push["client_id"], "user-1");
        let payload = push["payload"].as_str().unwrap();
        let encoded =
            encode_notification("auth.passwordResetToken", Some(json!({"t": "x"}))).unwrap();
        let encoded_value: Value = serde_json::from_str(&encoded).unwrap();
        assert_eq!(encoded_value["jsonrpc"], "2.0");
        assert_ne!(payload, encoded);
        let document: Value = serde_json::from_str(payload).unwrap();
        assert_eq!(document["jsonrpc"], "4.0");
        assert_eq!(document["method"], "auth.passwordResetToken");
        assert!(document.get("id").is_none());
        assert!(document.get("options").is_none());
    }

    #[tokio::test]
    async fn control_stay_dialect_2_sends_2_0() {
        let memory = Arc::new(Memory::new(vec![ok_body()]));
        let mut control = ControlClient::new(Arc::clone(&memory));
        control.stay_dialect_2();
        control
            .notify_client("user-1", "auth.passwordResetToken", Some(json!({"t": "x"})))
            .await
            .unwrap();
        let sent = memory.sent();
        let push: Value = serde_json::from_slice(&sent[0]).unwrap();
        let payload = push["payload"].as_str().unwrap();
        let document: Value = serde_json::from_str(payload).unwrap();
        assert_eq!(document["jsonrpc"], "2.0");
        assert_eq!(document["method"], "auth.passwordResetToken");
        assert_eq!(document["params"], json!({"t": "x"}));
        assert!(document.get("id").is_none());
        assert!(document.get("options").is_none());
    }

    #[tokio::test]
    async fn control_rejection_is_reported() {
        let memory = Arc::new(Memory::new(vec![Ok(Some(Bytes::from_static(
            br#"{"success":false,"error":"unknown client"}"#,
        )))]));
        let error = ControlClient::new(Arc::clone(&memory))
            .notify_client("nobody", "m", None)
            .await
            .unwrap_err();
        assert!(matches!(error, ControlError::Rejected(reason) if reason == "unknown client"));
    }

    #[tokio::test]
    async fn oversized_response_is_rejected() {
        let body = vec![b' '; MAX_RESPONSE_BYTES + 1];
        let memory = Arc::new(Memory::new(vec![Ok(Some(Bytes::from(body)))]));
        let error = ControlClient::new(memory)
            .register_client("c", "u")
            .await
            .unwrap_err();
        assert!(matches!(error, ControlError::Control(reason) if reason.contains("64")));
    }

    #[test]
    fn missing_control_addr_fails_before_connect() {
        for value in [None, Some(OsString::from("")), Some(OsString::from("   "))] {
            let error = require_control_addr(value).unwrap_err();
            assert!(
                matches!(error, ControlError::Control(reason) if reason == "GATEWAY_CONTROL_ADDR is required")
            );
        }
        let address = require_control_addr(Some(OsString::from("  127.0.0.1:9  "))).unwrap();
        assert_eq!(address, "127.0.0.1:9");
    }

    #[cfg(unix)]
    #[test]
    fn non_unicode_control_addr_is_required() {
        use std::os::unix::ffi::OsStringExt;

        let error = require_control_addr(Some(OsString::from_vec(vec![0xc3, 0x28]))).unwrap_err();
        assert!(
            matches!(error, ControlError::Control(reason) if reason == "GATEWAY_CONTROL_ADDR is required")
        );
    }
}
