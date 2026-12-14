//! TCP and TLS. One connection carries many JSON documents.
//!
//! `tcp` and `tls` split documents with [`json_rpc_transport::LineFraming`].
//! The reader and the writer run apart, so the flow is
//! [`json_rpc_transport::MessageFlow::OrderedDuplex`].
//! [`TcpClientTransport::send`] still returns the single response that
//! `rpc.negotiate` reads.
//!
//! Socket options go through [`apply_tcp_profile`] on the kernel socket.
//! There is no second TCP stack.
//!
//! `sctp` is a kernel association (`IPPROTO_SCTP`). One-to-one uses
//! `SOCK_STREAM`. One-to-many uses `SOCK_SEQPACKET`. [`apply_sctp_profile`]
//! sets RFC 6458 options before `connect` and `listen`. It does not use
//! [`apply_tcp_profile`]. One user record is one JSON document on `sctp`,
//! or one `WSU2` frame on `ws-sctp`.
//!
//! [`DtlsSctpSession`] stays off that path. RFC 6083 puts records from the
//! `dtls` crate into one user message. RFC 8261 carries opaque bytes inside
//! DTLS over UDP. This crate does not parse DTLS records and does not build
//! SCTP chunks for that UDP path. RFC 6951 lives in [`sctp_udp`]. The catalog
//! turns it on when [`sctp_unavailable`] is `Some`, when `IPPROTO_SCTP` `bind`
//! fails, or when [`sctp_bind_rejected`] is set. `ws-sctp` uses that same
//! association when the bind fails, and the user record starts with `WSU2`.
//! A successful bind stays on the kernel socket.
//! [`UdpSctpStream::connect_ip`] speaks `IPPROTO_SCTP` and is not the catalog path.
//!
//! [`IpfixExporter`] writes one RFC 7011 message for a separate export
//! association. The `sctp` reader and writer do not call it.

mod client;
mod dtls_sctp;
mod duplex;
mod http_json;
mod ipfix;
mod profile;
mod sctp;
mod sctp_account;
mod sctp_profile;
mod sctp_udp;
#[cfg(target_os = "linux")]
mod sctp_ip;
mod server;

/// ALPN for JSON-RPC over TLS. Callers put this on their `rustls` config.
pub const TLS_ALPN: &[u8] = b"json-rpc-tls";

pub use client::transports::http1::Http1ClientTransport;
pub use client::transports::tcp::TcpClientTransport;
pub use client::transports::tls::TlsClientTransport;
pub use dtls_sctp::{DtlsSctpMode, DtlsSctpSession};
pub use duplex::{
    ConnectionFraming, Decode, FramedClient, Handshake, LineCodec, PlainTcp, RunningTcp,
    drive_framed, serve_framed,
};
pub use ipfix::{IPFIX_VERSION, IpfixExporter, IpfixRecord};
pub use profile::{
    KernelTcpOptions, Multipath, TcpAoKeys, TcpCongestion, TcpExtension, TcpKeepalive, TcpProfile,
    TcpSocketEnd, TcpSocketReport, apply_tcp_profile, connect_tcp, encode_experimental_option,
    encode_tcp_option, refuse_linger_zero, refuse_md5_signature,
};
pub use sctp::{SctpListener, SctpRead, SctpSendFlags, SctpStream, SctpWrite, sctp_unavailable};
pub use sctp_udp::{
    UdpSctpListener, UdpSctpRead, UdpSctpStream, UdpSctpWrite, sctp_bind_rejected, udp_path_allowed,
};
pub use sctp_account::{
    SCTP_MIB_COUNTERS, SCTP_MIB_PROC_PATH, SctpMibSnapshot, parse_sctp_mib, read_sctp_mib,
    refuse_ipfix_export,
};
pub use sctp_profile::{
    SctpAddressMode, SctpAssocStatus, SctpAuthKey, SctpExtension, SctpLowerLayer, SctpManyDelivery,
    SctpPeerPath, SctpProfile, SctpReliability, SctpScheduler, SctpSocketEnd, SctpSocketReport,
    SctpSocketStyle, apply_sctp_profile,
};
pub use server::transports::http1::{
    HttpHealthReport, RunningHttp1, serve_http1, serve_http1_with_health,
};
pub use server::transports::tcp::{
    TlsPemError, serve, serve_tls, tls_acceptor_from_pem, tls_acceptor_from_pem_with_alpn,
};
pub use tokio_rustls::TlsAcceptor;
