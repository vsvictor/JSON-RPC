//! Datagram transport family.
//!
//! `udp`, `rtp`, `rudp`, `udplite`, `dccp`, and the `ws-*` forms of those
//! names carry dialects `"2.0"`, `"3.0"`, and `"4.0"`. `MessageFlow` is
//! `UnorderedDuplex`. Dialect 4.0 releases frames in `seq` order. Dialect 3.0
//! has no `seq`; the reader releases that stream in packet-number order.
//!
//! Feature `srt` links the existing libsrt crate (`tstrans-srt-sys`) and
//! exposes one ordered libsrt socket. `apply_srt_profile` runs before the
//! handshake. One libsrt message is one JSON document on `srt`, or one
//! `WSU2` frame on `ws-srt`. Without that feature this crate still builds.
//! [`srt_unavailable`] is the reason a live libsrt loopback stays skipped.

mod codec;
mod io;
mod pump;
mod reorder;

#[cfg(feature = "srt")]
mod srt;

#[cfg(all(test, feature = "srt"))]
mod srt_loopback;

#[cfg(all(test, feature = "srt"))]
mod srt_bonding;

pub use codec::UdpLiteConfig;
pub use io::{DCCP_UNAVAILABLE, UDP_LITE_UNAVAILABLE};
pub use pump::{
    DatagramServer, DccpClientTransport, RtpClientTransport, RudpClientTransport,
    UdpClientTransport, UdpLiteClientTransport, WsDccpClientTransport, WsRtpClientTransport,
    WsRudpClientTransport, WsUdpClientTransport, WsUdpLiteClientTransport, serve_dccp,
    serve_dccp_with, serve_rtp, serve_rudp, serve_udp, serve_udplite, serve_udplite_with_config,
    serve_ws_dccp, serve_ws_dccp_with, serve_ws_rtp, serve_ws_rudp, serve_ws_udp, serve_ws_udplite,
};

/// Why a live libsrt loopback cannot run.
///
/// `None` means this build called `srt_startup` successfully. `Some` is the
/// skip reason, including a build that did not enable feature `srt`.
#[cfg(feature = "srt")]
pub fn srt_unavailable() -> Option<String> {
    srt::link_error()
}

/// Why a live libsrt loopback cannot run.
///
/// Feature `srt` is off, so libsrt is not linked and this crate still builds.
#[cfg(not(feature = "srt"))]
pub fn srt_unavailable() -> Option<String> {
    Some("libsrt is not linked; json-rpc-datagram was built without feature srt".to_owned())
}

#[cfg(feature = "srt")]
pub use srt::{
    RAW_SRT_STREAM_ID, SrtAccepted, SrtApplication, SrtCongestion, SrtGroupMode, SrtGroupType,
    SrtHandshakeExtension, SrtListener, SrtProfile, SrtRead, SrtSocketReport, SrtStream, SrtWrite,
    WS_SRT_STREAM_ID,
};

#[cfg(test)]
mod tests {
    #[test]
    fn unavailable_srt_names_the_missing_link() {
        if let Some(reason) = super::srt_unavailable() {
            assert!(
                reason.contains("libsrt"),
                "skip reason names libsrt: {reason}"
            );
        }
    }
}
