//! Client transports.

pub mod http1;
pub mod http3;
pub mod quic;
pub mod sctp;
pub mod sctp_ip;
pub mod sctp_udp;
#[cfg(feature = "srt")]
pub mod srt;
#[cfg(not(feature = "srt"))]
pub mod srt_off;
pub mod tcp;
pub mod tls;
