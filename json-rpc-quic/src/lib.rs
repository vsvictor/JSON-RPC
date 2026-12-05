//! Raw QUIC. One JSON-RPC exchange is one bidirectional stream.
//!
//! A unary `"2.0"` document ends at FIN. A response with more than one frame
//! is a sequence of JSON lines on that same stream. RFC 9221 datagrams are a
//! side channel on that connection and do not carry a JSON-RPC document.
//! [`apply_quic_profile`] runs before [`quinn::Endpoint::new`].

pub mod client;
mod client_trust;
mod http_json;
mod identity;
mod profile;
pub mod server;

/// ALPN for raw JSON-RPC on QUIC.
pub const QUIC_ALPN: &[u8] = b"json-rpc";

/// ALPN for JSON-RPC WebSocket over QUIC. The listener is `serve_ws_quic`.
pub const WS_QUIC_ALPN: &[u8] = b"json-rpc-ws";

/// ALPN for HTTP/3 POST and for `ws-http3`.
pub const H3_ALPN: &[u8] = b"h3";

/// Connection close when the session ends cleanly.
pub const QUIC_NO_ERROR: u32 = 0;

/// Stream reset when the caller cancels one exchange.
pub const QUIC_REQUEST_CANCELLED: u32 = 0x10c;

/// Body of a transport ping. It is not a JSON-RPC document.
pub const CONTROL_PING: &[u8] = b"#json-rpc-control-ping";

/// Body of the ping response.
pub const CONTROL_PONG: &[u8] = b"#json-rpc-control-pong";

pub use client::transports::http3::Http3ClientTransport;
pub use client::transports::quic::QuicClientTransport;
pub use client_trust::QuicClientTrust;
pub use identity::{
    QuicIdentity, QuicPemError, quic_endpoint, quic_endpoint_with_alpn,
    quic_endpoint_with_client_roots, quic_identity_from_pem,
};
pub use profile::{
    QuicCongestion, QuicConnectionReport, QuicDatagramError, QuicEndpointReport, QuicExtension,
    QuicProfile, QuicProfileError, apply_quic_profile,
};
pub use server::transports::http3::{RunningHttp3, serve_http3};
pub use server::transports::quic::{RunningQuic, serve, serve_with};
