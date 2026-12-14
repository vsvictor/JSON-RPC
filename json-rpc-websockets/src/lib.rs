//! WebSocket transports.
//!
//! `ws-tcp` carries JSON-RPC inside the project envelope (`WSU2`) on a TCP
//! byte stream. That envelope is not an HTTP Upgrade and not RFC 6455.
//!
//! `ws-http1` and `ws-tls` are RFC 6455. `axum` upgrades clear HTTP/1.
//! `tokio-tungstenite` handshakes the client and the TLS server. After the
//! upgrade, one text or binary message is one JSON document. The reader and
//! the writer are split, so the flow is ordered duplex.
//!
//! `ws-quic` is the same `WSU2` envelope on one QUIC bidirectional stream.
//! The endpoint is already built with [`json_rpc_quic::apply_quic_profile`].
//! `ws-http3` is RFC 6455 after an HTTP/3 extended CONNECT. JSON sits in the
//! WebSocket frame. Unary HTTP/3 POST is not served here.
//!
//! Feature `srt` adds `srt` and `ws-srt` on a libsrt socket from
//! `json-rpc-datagram`. One libsrt message is one JSON document on `srt`,
//! or one `WSU2` frame on `ws-srt`. That JSON document has no added newline.
//! Without the feature, `connect` on both names returns `libsrt is not linked`.
//!
//! `sctp` uses a kernel SCTP association from `json-rpc-tcp` when
//! `IPPROTO_SCTP` opens. When that probe fails, or when `bind` fails, `sctp`
//! uses the userspace association in `json-rpc-tcp`: RFC 9260 chunks in a UDP
//! body (RFC 6951). [`IpSctpClientTransport`] is that association on
//! `IPPROTO_SCTP`. The catalog does not call it. `ws-sctp` uses the kernel
//! association when `bind` succeeds. When `bind` fails it uses the same
//! userspace association, and the user record is one `WSU2` frame. One user
//! record is one JSON document on `sctp`, or one `WSU2` frame on `ws-sctp`.
//! That frame is the project envelope, not RFC 6455.

mod client;
mod envelope;
mod prefix;
mod rfc6455;
mod sctp_frame;
mod server;
#[cfg(feature = "srt")]
mod srt_frame;

pub use client::transports::http1::WsHttp1ClientTransport;
pub use client::transports::http3::WsHttp3ClientTransport;
pub use client::transports::quic::WsQuicClientTransport;
pub use client::transports::sctp::{SctpClientTransport, WsSctpClientTransport};
pub use client::transports::sctp_ip::IpSctpClientTransport;
pub use client::transports::sctp_udp::{UdpSctpClientTransport, WsUdpSctpClientTransport};
#[cfg(feature = "srt")]
pub use client::transports::srt::{SrtClientTransport, WsSrtClientTransport};
#[cfg(not(feature = "srt"))]
pub use client::transports::srt_off::{SrtClientTransport, WsSrtClientTransport};
pub use client::transports::tcp::WsTcpClientTransport;
pub use client::transports::tls::WsTlsClientTransport;
pub use envelope::EnvelopeCodec;
pub use prefix::FramePrefix;
pub use server::transports::http1::{RunningWsHttp1, serve_ws_http1};
pub use server::transports::http3::{RunningWsHttp3, serve_ws_http3};
pub use server::transports::quic::{RunningWsQuic, serve_ws_quic};
pub use server::transports::sctp::{
    RunningSctp, RunningWsSctp, serve_sctp, serve_sctp_with_hook, serve_ws_sctp,
    serve_ws_sctp_with_hook,
};
pub use server::transports::sctp_udp::{
    RunningSctpUdp, RunningWsSctpUdp, serve_sctp_udp, serve_ws_sctp_udp,
};
#[cfg(feature = "srt")]
pub use server::transports::srt::{
    RunningSrt, RunningWsSrt, serve_srt, serve_srt_with_hook, serve_ws_srt, serve_ws_srt_with_hook,
};
pub use server::transports::tcp::{RunningWsTcp, serve_ws_tcp};
pub use server::transports::tls::{RunningWsTls, serve_ws_tls};
