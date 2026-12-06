//! QUIC extension profile for the existing `quinn` 0.11 endpoint.
//!
//! JSON-RPC stays on one bidirectional stream on path 0. RFC 9221 datagrams are
//! a side channel: they carry no JSON-RPC document and no `seq`. Version 2 and
//! compatible negotiation are installed on the patched `quinn-proto`. Multipath
//! stays off unless the profile sets it. `multipath: true` advertises
//! `initial_max_path_id` 1 and does not open path 1. A keep-alive outside
//! 15 seconds inclusive and strictly below 30 seconds is refused before any
//! setter runs.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use quinn::{Connection, EndpointConfig, SendDatagramError, TransportConfig};
use tokio::sync::mpsc;

/// Application queue of incoming datagrams. A full queue drops the new one.
pub(crate) const DATAGRAM_QUEUE: usize = 32;

/// One mebibyte, the receive and send buffer used when datagrams are on.
const DATAGRAM_BUFFER_BYTES: usize = 1024 * 1024;

/// QUIC version 1. The client's first Initial uses this value.
const QUIC_VERSION_1: u32 = 0x0000_0001;

/// QUIC version 2, RFC 9369.
const QUIC_VERSION_2: u32 = 0x6b33_43cf;

/// Grease versions a default `quinn` endpoint already advertises.
const GREASE_VERSIONS: &[u32] = &[
    0xff00_001d,
    0xff00_001e,
    0xff00_001f,
    0xff00_0020,
    0xff00_0021,
    0xff00_0022,
];

/// One QUIC extension named by the endpoint or connection report.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuicExtension {
    /// RFC 9221 datagrams, frames `0x30` and `0x31`.
    Datagram,
    /// RFC 9287 grease of the reserved header bit.
    GreaseQuicBit,
    /// RFC 9368 compatible version negotiation, parameter `0x11`.
    CompatibleVersionNegotiation,
    /// RFC 9369 QUIC version 2, version `0x6b3343cf`.
    Version2,
    /// RFC 10069 multipath. The JSON-RPC stream stays on path 0.
    Multipath,
    /// RFC 9001 0-RTT. Recorded when the switch is off.
    ZeroRtt,
    /// RFC 9114. A raw session stays off HTTP/3.
    Http3,
    /// RFC 9204 QPACK.
    Qpack,
    /// RFC 9220 WebSocket over HTTP/3.
    WebSocketOverHttp3,
    /// RFC 9250 DNS over QUIC.
    DnsOverQuic,
    /// RFC 9218 HTTP priorities.
    HttpPriorities,
    /// RFC 9297 HTTP datagrams.
    HttpDatagram,
    /// RFC 9298 UDP proxying.
    ProxyUdp,
    /// RFC 9484 IP proxying.
    ProxyIp,
    /// RFC 9443 multiplexed scheme.
    MultiplexScheme,
    /// RFC 9312 spin bit. Recorded when the switch is off.
    SpinBit,
    /// qlog capture. Recorded when the switch is on and the crate feature is off.
    Qlog,
}

/// Congestion controller this `quinn` installs.
///
/// [`QuicProfile::bbr`] installs BBR. Otherwise this value selects Cubic or NewReno.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuicCongestion {
    /// RFC 9438. The `quinn` default controller.
    Cubic,
    /// RFC 9002 example, `quinn::congestion::NewRenoConfig`.
    NewReno,
    /// BBR, `quinn::congestion::BbrConfig`.
    Bbr,
}

/// Switches this `quinn` can actually apply.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuicProfile {
    /// RFC 9221 receive and send buffers. `false` disables receive.
    pub datagrams: bool,
    /// RFC 9287 grease of the reserved bit.
    pub grease_quic_bit: bool,
    /// RFC 9438 or the RFC 9002 NewReno example. Ignored when `bbr` is set.
    pub congestion: QuicCongestion,
    /// RFC 9312 spin bit.
    pub spin: bool,
    /// Idle keep-alive. `None` leaves the interval unset.
    ///
    /// A set value is allowed from 15 seconds inclusive and strictly below
    /// 30 seconds. Anything else refuses the profile before a setter runs.
    pub keep_alive: Option<Duration>,
    /// RFC 9001 early data. `false` keeps the full handshake.
    pub zero_rtt: bool,
    /// RFC 9369. `false` omits `0x6b3343cf` from the version list.
    pub version_2: bool,
    /// RFC 9368 parameter `0x11`. `false` omits it.
    pub compatible_version_negotiation: bool,
    /// RFC 10069 parameter `0x3e`. `true` sets `initial_max_path_id` to 1 and
    /// does not open path 1. `false` omits the parameter.
    pub multipath: bool,
    /// BBR. `true` installs `BbrConfig` and the report names [`QuicCongestion::Bbr`].
    pub bbr: bool,
    /// ACK frequency extension. `false` leaves the setter unset.
    pub ack_frequency: bool,
    /// qlog capture. Without the crate feature the report names [`QuicExtension::Qlog`].
    pub qlog: bool,
}

impl Default for QuicProfile {
    fn default() -> Self {
        Self {
            datagrams: true,
            grease_quic_bit: true,
            congestion: QuicCongestion::Cubic,
            spin: true,
            keep_alive: None,
            zero_rtt: false,
            version_2: true,
            compatible_version_negotiation: true,
            multipath: false,
            bbr: false,
            ack_frequency: false,
            qlog: false,
        }
    }
}

/// Snapshot of the endpoint after [`apply_quic_profile`].
///
/// Fields stay private so a caller cannot change the snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuicEndpointReport {
    grease_quic_bit: bool,
    versions: Vec<u32>,
    datagrams: bool,
    congestion: QuicCongestion,
    spin: bool,
    keep_alive: Option<Duration>,
    unsupported: Vec<QuicExtension>,
}

impl QuicEndpointReport {
    /// Grease of the reserved bit is enabled on this endpoint.
    pub fn grease_quic_bit(&self) -> bool {
        self.grease_quic_bit
    }

    /// Versions the endpoint advertises. Version 1 is always present. Version 2
    /// is present when that switch is on. The grease range follows them.
    pub fn versions(&self) -> &[u32] {
        &self.versions
    }

    /// Datagram receive is enabled.
    pub fn datagrams(&self) -> bool {
        self.datagrams
    }

    /// Controller installed for this endpoint.
    pub fn congestion(&self) -> QuicCongestion {
        self.congestion
    }

    /// Spin bit is enabled on this endpoint.
    pub fn spin(&self) -> bool {
        self.spin
    }

    /// Keep-alive interval installed for this endpoint.
    pub fn keep_alive(&self) -> Option<Duration> {
        self.keep_alive
    }

    /// Extensions this stack does not perform, plus switches that are off.
    pub fn unsupported(&self) -> &[QuicExtension] {
        &self.unsupported
    }
}

/// Snapshot of one open connection.
///
/// Fields stay private so a caller cannot change the snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuicConnectionReport {
    datagrams: bool,
    version: u32,
    unsupported: Vec<QuicExtension>,
}

impl QuicConnectionReport {
    pub(crate) fn from_connection(connection: &Connection, profile: &QuicProfile) -> Self {
        let stats = connection.stats();
        let version = if stats.negotiated_version == 0 {
            QUIC_VERSION_1
        } else {
            stats.negotiated_version
        };
        let datagrams = connection.max_datagram_size().is_some();
        Self {
            datagrams,
            version,
            unsupported: connection_unsupported(
                profile,
                version,
                stats.peer_initial_max_path_id,
                datagrams,
            ),
        }
    }

    /// `max_datagram_size()` returned `Some`.
    pub fn datagrams(&self) -> bool {
        self.datagrams
    }

    /// Version in use after the handshake.
    ///
    /// A typical pair reports `0x6b3343cf`. A profile without version 2, or a
    /// peer that omitted parameter `0x11`, reports `0x00000001`.
    pub fn version(&self) -> u32 {
        self.version
    }

    /// Extensions this connection does not have.
    pub fn unsupported(&self) -> &[QuicExtension] {
        &self.unsupported
    }
}

/// Failure of one datagram send or receive.
///
/// A dropped datagram is not an error of the bidirectional stream. The reader
/// discards it when the queue is full and leaves the stream alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuicDatagramError {
    /// The profile turned datagrams off, or `quinn` reports them disabled.
    Disabled,
    /// The peer did not advertise datagram support.
    UnsupportedByPeer,
    /// The payload does not fit in one datagram.
    TooLarge,
    /// The connection is closed, or the listener has not accepted one yet.
    Closed,
}

impl std::fmt::Display for QuicDatagramError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Disabled => "QUIC datagrams are disabled",
            Self::UnsupportedByPeer => "peer does not support QUIC datagrams",
            Self::TooLarge => "QUIC datagram is too large",
            Self::Closed => "QUIC connection is closed",
        })
    }
}

impl std::error::Error for QuicDatagramError {}

/// Apply `profile` to the endpoint and transport configuration.
///
/// Call this before [`quinn::Endpoint::new`]. [`quinn::Endpoint::server`] and
/// [`quinn::Endpoint::client`] install [`EndpointConfig::default`] themselves,
/// so the profile does not reach an endpoint built that way. Pass the same
/// [`TransportConfig`] to [`quinn::ServerConfig::transport_config`] and
/// [`quinn::ClientConfig::transport_config`] before the handshake.
///
/// The profile calls [`EndpointConfig::grease_quic_bit`] and replaces the
/// version list with version 1, version 2 when that switch is on, and the
/// grease range `quinn` already uses. Compatible negotiation sends transport
/// parameter `0x11`. Idle timeout and path MTU discovery stay as `quinn` built
/// them. `bbr` installs BBR in place of Cubic or NewReno. ACK frequency is set
/// only when that switch is on. The BBR offload increment is recorded on
/// `BbrConfig` only when both switches are on. qlog is attached only when crate feature `qlog`
/// is enabled, and this function does not open a file. A successful default
/// profile leaves `initial_max_path_id` unset, so parameter `0x3e` is not sent.
/// `multipath: true` sets `initial_max_path_id` to 1 (path 0 and one extra) and
/// does not open path 1.
///
/// # Errors
///
/// [`QuicProfileError`] when `keep_alive` is set and is outside 15 seconds
/// inclusive and strictly below 30 seconds. The check runs before any setter.
/// `endpoint` and `transport` are left as they were passed in, and this
/// function does not build an endpoint.
pub fn apply_quic_profile(
    endpoint: &mut EndpointConfig,
    transport: &mut TransportConfig,
    profile: &QuicProfile,
) -> Result<QuicEndpointReport, QuicProfileError> {
    if profile
        .keep_alive
        .is_some_and(|interval| !keep_alive_fits(interval))
    {
        return Err(QuicProfileError::keep_alive());
    }
    let versions = advertised_versions(profile);
    endpoint.supported_versions(versions.clone());
    endpoint.grease_quic_bit(profile.grease_quic_bit);
    transport.send_version_information(profile.compatible_version_negotiation);
    let path_id = if profile.multipath {
        Some(quinn::VarInt::from_u32(1))
    } else {
        None
    };
    transport.initial_max_path_id(path_id);
    if profile.datagrams {
        transport.datagram_receive_buffer_size(Some(DATAGRAM_BUFFER_BYTES));
        transport.datagram_send_buffer_size(DATAGRAM_BUFFER_BYTES);
    } else {
        transport.datagram_receive_buffer_size(None);
    }
    // The `bbr` switch selects the controller. A `Bbr` field with the switch
    // off still installs Cubic, and the report names the controller installed.
    // The ACK-frequency increment is stored on BbrConfig only when both switches
    // are on. `ack_frequency` alone leaves Cubic and builds no BBR budget.
    let ack_frequency = profile
        .ack_frequency
        .then(quinn::AckFrequencyConfig::default);
    let congestion = if profile.bbr {
        let mut bbr = quinn::congestion::BbrConfig::default();
        if let Some(ack) = ack_frequency.as_ref() {
            bbr.ack_frequency_offload(ack);
        }
        transport.congestion_controller_factory(Arc::new(bbr));
        QuicCongestion::Bbr
    } else {
        match profile.congestion {
            QuicCongestion::NewReno => {
                transport.congestion_controller_factory(Arc::new(
                    quinn::congestion::NewRenoConfig::default(),
                ));
                QuicCongestion::NewReno
            }
            QuicCongestion::Cubic | QuicCongestion::Bbr => {
                transport.congestion_controller_factory(Arc::new(
                    quinn::congestion::CubicConfig::default(),
                ));
                QuicCongestion::Cubic
            }
        }
    };
    if let Some(ack) = ack_frequency {
        transport.ack_frequency_config(Some(ack));
    }
    #[cfg(feature = "qlog")]
    if profile.qlog {
        transport.qlog_stream(quinn::QlogConfig::default().into_stream());
    }
    transport.allow_spin(profile.spin);
    if let Some(interval) = profile.keep_alive {
        transport.keep_alive_interval(Some(interval));
    }
    Ok(QuicEndpointReport {
        grease_quic_bit: profile.grease_quic_bit,
        versions,
        datagrams: profile.datagrams,
        congestion,
        spin: profile.spin,
        keep_alive: profile.keep_alive,
        unsupported: endpoint_unsupported(profile),
    })
}

/// [`apply_quic_profile`] refused the profile before any setter ran.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuicProfileError {
    kind: ProfileRefusal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProfileRefusal {
    KeepAlive,
}

impl QuicProfileError {
    fn keep_alive() -> Self {
        Self {
            kind: ProfileRefusal::KeepAlive,
        }
    }
}

impl std::fmt::Display for QuicProfileError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self.kind {
            ProfileRefusal::KeepAlive => {
                "QUIC keep-alive does not fit between the UDP minimum and the idle timeout"
            }
        })
    }
}

impl std::error::Error for QuicProfileError {}

/// Lower bound from RFC 8085. The idle timeout of a default `quinn` config is 30 seconds.
const KEEP_ALIVE_MIN: Duration = Duration::from_secs(15);
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

fn keep_alive_fits(interval: Duration) -> bool {
    interval >= KEEP_ALIVE_MIN && interval < IDLE_TIMEOUT
}

const FIXED_UNSUPPORTED: [QuicExtension; 9] = [
    QuicExtension::Http3,
    QuicExtension::Qpack,
    QuicExtension::WebSocketOverHttp3,
    QuicExtension::DnsOverQuic,
    QuicExtension::HttpPriorities,
    QuicExtension::HttpDatagram,
    QuicExtension::ProxyUdp,
    QuicExtension::ProxyIp,
    QuicExtension::MultiplexScheme,
];

fn advertised_versions(profile: &QuicProfile) -> Vec<u32> {
    let mut versions = Vec::with_capacity(2 + GREASE_VERSIONS.len());
    versions.push(QUIC_VERSION_1);
    if profile.version_2 {
        versions.push(QUIC_VERSION_2);
    }
    versions.extend_from_slice(GREASE_VERSIONS);
    versions
}

fn fixed_unsupported() -> Vec<QuicExtension> {
    FIXED_UNSUPPORTED.to_vec()
}

fn push_switch_gaps(
    unsupported: &mut Vec<QuicExtension>,
    profile: &QuicProfile,
    version_missing: bool,
    peer_omitted_path: bool,
) {
    if !profile.compatible_version_negotiation {
        unsupported.push(QuicExtension::CompatibleVersionNegotiation);
    }
    if version_missing {
        unsupported.push(QuicExtension::Version2);
    }
    if !profile.multipath || peer_omitted_path {
        unsupported.push(QuicExtension::Multipath);
    }
    if !profile.zero_rtt {
        unsupported.push(QuicExtension::ZeroRtt);
    }
}

fn endpoint_unsupported(profile: &QuicProfile) -> Vec<QuicExtension> {
    let mut unsupported = fixed_unsupported();
    push_switch_gaps(&mut unsupported, profile, !profile.version_2, false);
    push_side_channels(&mut unsupported, profile, profile.datagrams);
    push_qlog_gap(&mut unsupported, profile);
    unsupported
}

fn connection_unsupported(
    profile: &QuicProfile,
    version: u32,
    peer_sent_path_id: bool,
    datagrams: bool,
) -> Vec<QuicExtension> {
    let mut unsupported = fixed_unsupported();
    push_switch_gaps(
        &mut unsupported,
        profile,
        version != QUIC_VERSION_2,
        !peer_sent_path_id,
    );
    push_side_channels(&mut unsupported, profile, datagrams);
    push_qlog_gap(&mut unsupported, profile);
    unsupported
}

fn push_qlog_gap(unsupported: &mut Vec<QuicExtension>, profile: &QuicProfile) {
    if profile.qlog && !cfg!(feature = "qlog") {
        unsupported.push(QuicExtension::Qlog);
    }
}

fn push_side_channels(
    unsupported: &mut Vec<QuicExtension>,
    profile: &QuicProfile,
    datagrams: bool,
) {
    if !datagrams {
        unsupported.push(QuicExtension::Datagram);
    }
    if !profile.grease_quic_bit {
        unsupported.push(QuicExtension::GreaseQuicBit);
    }
    if !profile.spin {
        unsupported.push(QuicExtension::SpinBit);
    }
}

/// One unary `"3.0"` or `"4.0"` request that may be written before the handshake
/// is confirmed.
///
/// The buffer has to pass [`json_rpc_core::decode_message`] as a single request.
/// It needs `options.idempotencyKey`, it must not set `options.stream`, and the
/// method must not be `rpc.negotiate`. A second JSON value, `"2.0"`, a `WSU2`
/// frame, and a stream fail the check. `"2.0"` with `options` is `-32600` from
/// that decoder.
pub(crate) fn early_document_allowed(bytes: &[u8]) -> bool {
    let mut allowed = json_rpc_core::DialectSet::empty();
    allowed.insert(json_rpc_core::Dialect::V2);
    allowed.insert(json_rpc_core::Dialect::V3);
    allowed.insert(json_rpc_core::Dialect::V4);
    let Ok(json_rpc_core::Message::Request(request)) =
        json_rpc_core::decode_message(bytes, allowed)
    else {
        return false;
    };
    if !matches!(
        request.dialect,
        json_rpc_core::Dialect::V3 | json_rpc_core::Dialect::V4
    ) {
        return false;
    }
    if !matches!(request.options().stream(), json_rpc_core::StreamOption::Off) {
        return false;
    }
    if request.options().idempotency_key().is_none() {
        return false;
    }
    let Some(method) = request.method.as_deref() else {
        return false;
    };
    method != "rpc.negotiate"
}

pub(crate) fn map_send_datagram(error: SendDatagramError) -> QuicDatagramError {
    match error {
        SendDatagramError::UnsupportedByPeer => QuicDatagramError::UnsupportedByPeer,
        SendDatagramError::Disabled => QuicDatagramError::Disabled,
        SendDatagramError::TooLarge => QuicDatagramError::TooLarge,
        SendDatagramError::ConnectionLost(_) => QuicDatagramError::Closed,
    }
}

/// Read datagrams until the connection stops yielding them.
///
/// A full [`DATAGRAM_QUEUE`] drops the datagram. A read error ends this task
/// only. The bidirectional stream is not reset and the connection is not closed.
pub(crate) fn spawn_datagram_reader(connection: Connection, tx: mpsc::Sender<Bytes>) {
    tokio::spawn(async move {
        loop {
            let bytes = match connection.read_datagram().await {
                Ok(bytes) => bytes,
                Err(_) => return,
            };
            match tx.try_send(bytes) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => {}
                Err(mpsc::error::TrySendError::Closed(_)) => return,
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::time::Duration;

    use super::{
        FIXED_UNSUPPORTED, GREASE_VERSIONS, QUIC_VERSION_1, QUIC_VERSION_2, QuicCongestion,
        QuicExtension, QuicProfile, advertised_versions, apply_quic_profile, early_document_allowed,
    };
    use quinn::{EndpointConfig, TransportConfig};

    #[test]
    fn default_profile_offers_version_2_and_the_nine_name_prefix() {
        let profile = QuicProfile::default();
        assert!(profile.grease_quic_bit);
        assert!(profile.datagrams);
        assert!(profile.spin);
        assert!(profile.keep_alive.is_none());
        assert!(!profile.zero_rtt);
        assert!(profile.version_2);
        assert!(profile.compatible_version_negotiation);
        assert!(!profile.multipath);
        assert!(!profile.bbr);
        assert!(!profile.ack_frequency);
        assert!(!profile.qlog);
        assert_eq!(profile.congestion, QuicCongestion::Cubic);

        let mut endpoint = EndpointConfig::default();
        let mut transport = TransportConfig::default();
        let report = apply_quic_profile(&mut endpoint, &mut transport, &profile).expect("profile");

        assert!(report.grease_quic_bit());
        assert!(report.datagrams());
        assert!(report.spin());
        assert!(report.keep_alive().is_none());
        assert_eq!(report.congestion(), QuicCongestion::Cubic);
        let versions = advertised_versions(&profile);
        assert_eq!(versions[0], QUIC_VERSION_1);
        assert!(versions.contains(&QUIC_VERSION_2));
        assert_eq!(versions.len(), 2 + GREASE_VERSIONS.len());
        assert_eq!(report.versions(), versions.as_slice());
        let mut expected = FIXED_UNSUPPORTED.to_vec();
        expected.push(QuicExtension::Multipath);
        expected.push(QuicExtension::ZeroRtt);
        assert_eq!(report.unsupported(), expected.as_slice());
        assert!(
            !report
                .unsupported()
                .contains(&QuicExtension::CompatibleVersionNegotiation)
        );
        assert!(!report.unsupported().contains(&QuicExtension::Version2));
        assert!(report.unsupported().contains(&QuicExtension::Multipath));
        assert!(report.unsupported().contains(&QuicExtension::ZeroRtt));
        assert!(!report.unsupported().contains(&QuicExtension::Datagram));
        assert!(!report.unsupported().contains(&QuicExtension::GreaseQuicBit));
        assert!(!report.unsupported().contains(&QuicExtension::SpinBit));

        let endpoint_text = format!("{endpoint:?}");
        assert!(endpoint_text.contains("grease_quic_bit: true"));
        assert!(endpoint_text.contains(&format!("supported_versions: {versions:?}")));
        assert!(endpoint_text.contains(&QUIC_VERSION_2.to_string()));

        let bytes = 1024 * 1024;
        let transport_text = format!("{transport:?}");
        assert!(transport_text.contains(&format!("datagram_receive_buffer_size: Some({bytes})")));
        assert!(transport_text.contains(&format!("datagram_send_buffer_size: {bytes}")));
        assert!(transport_text.contains("allow_spin: true"));
        assert!(transport_text.contains("keep_alive_interval: None"));
        assert!(transport_text.contains("send_version_information: true"));
        assert!(transport_text.contains("initial_max_path_id: None"));
        assert!(transport_text.contains("ack_frequency_config: None"));
        assert_transport_keeps_idle_and_mtu(&transport_text);
    }

    #[test]
    fn early_data_allows_one_keyed_unary_3_or_4() {
        let allowed_3 =
            br#"{"jsonrpc":"3.0","method":"charge","id":1,"options":{"idempotencyKey":"retry-1"}}"#;
        let allowed_4 =
            br#"{"jsonrpc":"4.0","method":"charge","id":1,"options":{"idempotencyKey":"retry-1"}}"#;
        assert!(early_document_allowed(allowed_3));
        assert!(early_document_allowed(allowed_4));

        let version_2 = br#"{"jsonrpc":"2.0","method":"charge","id":1,"options":{"idempotencyKey":"retry-1"}}"#;
        let mut dialects = json_rpc_core::DialectSet::empty();
        dialects.insert(json_rpc_core::Dialect::V2);
        dialects.insert(json_rpc_core::Dialect::V3);
        dialects.insert(json_rpc_core::Dialect::V4);
        let error = json_rpc_core::decode_message(version_2, dialects).unwrap_err();
        assert_eq!(error.code, -32600);
        assert!(!early_document_allowed(version_2));
        assert!(!early_document_allowed(
            br#"{"jsonrpc":"2.0","method":"charge","id":1}"#
        ));

        let mut second = allowed_3.to_vec();
        second.extend_from_slice(allowed_3);
        assert!(!early_document_allowed(&second));
        assert!(!early_document_allowed(
            br#"{"jsonrpc":"3.0","method":"charge","id":1,"options":{"stream":true,"idempotencyKey":"retry-1"}}"#
        ));
        assert!(!early_document_allowed(
            br#"{"jsonrpc":"3.0","method":"rpc.negotiate","id":1,"options":{"idempotencyKey":"retry-1"}}"#
        ));
        assert!(!early_document_allowed(
            br#"{"jsonrpc":"3.0","method":"charge","id":1}"#
        ));
        assert!(!early_document_allowed(b"WSU2\x01\x01\x00\x00\x00\x02{}"));
        assert!(!early_document_allowed(crate::CONTROL_PING));
    }

    #[test]
    fn switches_off_follow_the_nine_name_prefix() {
        let profile = QuicProfile {
            zero_rtt: false,
            version_2: false,
            compatible_version_negotiation: false,
            multipath: false,
            datagrams: false,
            grease_quic_bit: false,
            spin: false,
            ..QuicProfile::default()
        };
        let mut endpoint = EndpointConfig::default();
        let mut transport = TransportConfig::default();
        let report = apply_quic_profile(&mut endpoint, &mut transport, &profile).expect("profile");
        let mut expected = FIXED_UNSUPPORTED.to_vec();
        expected.extend([
            QuicExtension::CompatibleVersionNegotiation,
            QuicExtension::Version2,
            QuicExtension::Multipath,
            QuicExtension::ZeroRtt,
            QuicExtension::Datagram,
            QuicExtension::GreaseQuicBit,
            QuicExtension::SpinBit,
        ]);
        assert_eq!(report.unsupported(), expected.as_slice());
        assert_eq!(report.versions()[0], QUIC_VERSION_1);
        assert!(!report.versions().contains(&QUIC_VERSION_2));
        assert_eq!(report.versions().len(), 1 + GREASE_VERSIONS.len());
        let transport_text = format!("{transport:?}");
        assert!(transport_text.contains("send_version_information: false"));
        assert!(transport_text.contains("initial_max_path_id: None"));
        let _ = endpoint;
    }

    #[test]
    fn disabled_datagrams_and_grease_follow_the_prefix() {
        let profile = QuicProfile {
            datagrams: false,
            grease_quic_bit: false,
            ..QuicProfile::default()
        };
        let mut endpoint = EndpointConfig::default();
        let mut transport = TransportConfig::default();
        let report = apply_quic_profile(&mut endpoint, &mut transport, &profile).expect("profile");

        assert!(!report.grease_quic_bit());
        assert!(!report.datagrams());
        let mut expected = FIXED_UNSUPPORTED.to_vec();
        expected.push(QuicExtension::Multipath);
        expected.push(QuicExtension::ZeroRtt);
        expected.push(QuicExtension::Datagram);
        expected.push(QuicExtension::GreaseQuicBit);
        assert_eq!(report.unsupported(), expected.as_slice());
        assert!(!report.unsupported().contains(&QuicExtension::SpinBit));
        let endpoint_text = format!("{endpoint:?}");
        assert!(endpoint_text.contains("grease_quic_bit: false"));
        let transport_text = format!("{transport:?}");
        assert!(transport_text.contains("datagram_receive_buffer_size: None"));
    }

    #[test]
    fn multipath_true_leaves_the_config() {
        let profile = QuicProfile {
            multipath: true,
            ..QuicProfile::default()
        };
        let mut endpoint = EndpointConfig::default();
        let mut transport = TransportConfig::default();
        let report = apply_quic_profile(&mut endpoint, &mut transport, &profile).expect("profile");
        let transport_text = format!("{transport:?}");
        assert!(transport_text.contains("initial_max_path_id: Some(1)"));
        assert!(!report.unsupported().contains(&QuicExtension::Multipath));
        assert!(report.unsupported().contains(&QuicExtension::ZeroRtt));

        let refused = QuicProfile {
            multipath: true,
            keep_alive: Some(Duration::from_secs(14)),
            ..QuicProfile::default()
        };
        let mut endpoint = EndpointConfig::default();
        let mut transport = TransportConfig::default();
        let before_endpoint = format!("{endpoint:?}");
        let before_transport = format!("{transport:?}");
        let error =
            apply_quic_profile(&mut endpoint, &mut transport, &refused).expect_err("rejected");
        assert_eq!(
            error.to_string(),
            "QUIC keep-alive does not fit between the UDP minimum and the idle timeout"
        );
        assert_eq!(format!("{endpoint:?}"), before_endpoint);
        assert_eq!(format!("{transport:?}"), before_transport);
    }

    #[test]
    fn keep_alive_outside_the_window_leaves_the_config() {
        for interval in [
            Duration::ZERO,
            Duration::from_secs(14),
            Duration::from_secs(30),
        ] {
            let profile = QuicProfile {
                keep_alive: Some(interval),
                ..QuicProfile::default()
            };
            let mut endpoint = EndpointConfig::default();
            let mut transport = TransportConfig::default();
            let before_endpoint = format!("{endpoint:?}");
            let before_transport = format!("{transport:?}");
            let error =
                apply_quic_profile(&mut endpoint, &mut transport, &profile).expect_err("rejected");
            assert_eq!(
                error.to_string(),
                "QUIC keep-alive does not fit between the UDP minimum and the idle timeout"
            );
            assert_eq!(format!("{endpoint:?}"), before_endpoint);
            assert_eq!(format!("{transport:?}"), before_transport);
        }
    }

    #[test]
    fn keep_alive_inside_the_window_is_installed() {
        for interval in [Duration::from_secs(15), Duration::from_secs(29)] {
            let profile = QuicProfile {
                keep_alive: Some(interval),
                ..QuicProfile::default()
            };
            let mut endpoint = EndpointConfig::default();
            let mut transport = TransportConfig::default();
            let report =
                apply_quic_profile(&mut endpoint, &mut transport, &profile).expect("profile");
            assert_eq!(report.keep_alive(), Some(interval));
            let transport_text = format!("{transport:?}");
            assert!(transport_text.contains(&format!("keep_alive_interval: Some({interval:?})")));
            assert_transport_keeps_idle_and_mtu(&transport_text);
        }
    }

    #[test]
    fn spin_off_is_recorded_after_the_prefix() {
        let profile = QuicProfile {
            spin: false,
            ..QuicProfile::default()
        };
        let mut endpoint = EndpointConfig::default();
        let mut transport = TransportConfig::default();
        let report = apply_quic_profile(&mut endpoint, &mut transport, &profile).expect("profile");
        assert!(!report.spin());
        assert_eq!(
            &report.unsupported()[..FIXED_UNSUPPORTED.len()],
            FIXED_UNSUPPORTED.as_slice()
        );
        assert_eq!(
            report.unsupported().last().copied(),
            Some(QuicExtension::SpinBit)
        );
        assert!(!report.unsupported().contains(&QuicExtension::Datagram));
        assert!(!report.unsupported().contains(&QuicExtension::GreaseQuicBit));
        assert!(format!("{transport:?}").contains("allow_spin: false"));
        let _ = endpoint;
    }

    #[test]
    fn new_reno_is_read_from_the_report() {
        let profile = QuicProfile {
            congestion: QuicCongestion::NewReno,
            ..QuicProfile::default()
        };
        let mut endpoint = EndpointConfig::default();
        let mut transport = TransportConfig::default();
        let report = apply_quic_profile(&mut endpoint, &mut transport, &profile).expect("profile");
        assert_eq!(report.congestion(), QuicCongestion::NewReno);
        assert_eq!(
            &report.unsupported()[..FIXED_UNSUPPORTED.len()],
            FIXED_UNSUPPORTED.as_slice()
        );
        let _ = (endpoint, transport);
    }

    #[test]
    fn bbr_true_names_bbr_in_the_report() {
        let profile = QuicProfile {
            bbr: true,
            ..QuicProfile::default()
        };
        let mut endpoint = EndpointConfig::default();
        let mut transport = TransportConfig::default();
        let report = apply_quic_profile(&mut endpoint, &mut transport, &profile).expect("profile");
        assert_eq!(report.congestion(), QuicCongestion::Bbr);
        let mut expected = FIXED_UNSUPPORTED.to_vec();
        expected.push(QuicExtension::Multipath);
        expected.push(QuicExtension::ZeroRtt);
        assert_eq!(report.unsupported(), expected.as_slice());
        let _ = (endpoint, transport);
    }

    #[test]
    fn bbr_and_ack_frequency_share_one_profile() {
        let profile = QuicProfile {
            bbr: true,
            ack_frequency: true,
            ..QuicProfile::default()
        };
        let mut endpoint = EndpointConfig::default();
        let mut transport = TransportConfig::default();
        let report = apply_quic_profile(&mut endpoint, &mut transport, &profile).expect("profile");
        assert_eq!(report.congestion(), QuicCongestion::Bbr);
        assert!(format!("{transport:?}").contains("ack_frequency_config: Some"));
        let _ = endpoint;
    }

    #[test]
    fn ack_frequency_true_sets_the_config() {
        let profile = QuicProfile {
            ack_frequency: true,
            ..QuicProfile::default()
        };
        let mut endpoint = EndpointConfig::default();
        let mut transport = TransportConfig::default();
        let report = apply_quic_profile(&mut endpoint, &mut transport, &profile).expect("profile");
        let mut expected = FIXED_UNSUPPORTED.to_vec();
        expected.push(QuicExtension::Multipath);
        expected.push(QuicExtension::ZeroRtt);
        assert_eq!(report.unsupported(), expected.as_slice());
        assert!(format!("{transport:?}").contains("ack_frequency_config: Some"));
        let _ = endpoint;
    }

    #[cfg(not(feature = "qlog"))]
    #[test]
    fn qlog_true_without_the_feature_appends_the_name() {
        let profile = QuicProfile {
            qlog: true,
            ..QuicProfile::default()
        };
        let mut endpoint = EndpointConfig::default();
        let mut transport = TransportConfig::default();
        let report = apply_quic_profile(&mut endpoint, &mut transport, &profile).expect("profile");
        let mut expected = FIXED_UNSUPPORTED.to_vec();
        expected.push(QuicExtension::Multipath);
        expected.push(QuicExtension::ZeroRtt);
        expected.push(QuicExtension::Qlog);
        assert_eq!(report.unsupported(), expected.as_slice());
        let _ = (endpoint, transport);
    }

    #[cfg(feature = "qlog")]
    #[test]
    fn qlog_true_with_the_feature_omits_the_name() {
        let profile = QuicProfile {
            qlog: true,
            ..QuicProfile::default()
        };
        let mut endpoint = EndpointConfig::default();
        let mut transport = TransportConfig::default();
        let report = apply_quic_profile(&mut endpoint, &mut transport, &profile).expect("profile");
        let mut expected = FIXED_UNSUPPORTED.to_vec();
        expected.push(QuicExtension::Multipath);
        expected.push(QuicExtension::ZeroRtt);
        assert_eq!(report.unsupported(), expected.as_slice());
        assert!(!report.unsupported().contains(&QuicExtension::Qlog));
        let _ = (endpoint, transport);
    }

    #[test]
    fn production_text_does_not_call_forbidden_setters() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut files = Vec::new();
        collect(&root.join("src"), &mut files);
        let needles = [
            "mtu_discovery_config(None)",
            "migration(false)",
            "max_idle_timeout(None)",
            "pad_to_mtu(true)",
            "enable_segmentation_offload(false)",
            "709a50c4",
        ];
        for path in files {
            let text = std::fs::read_to_string(&path).expect("read");
            let production = strip_cfg_test(&text);
            for needle in needles {
                assert!(
                    !production.contains(needle),
                    "{needle} in {}",
                    path.display()
                );
            }
        }
        let manifest = std::fs::read_to_string(root.join("Cargo.toml")).expect("manifest");
        let quinn_line = manifest
            .lines()
            .find(|line| {
                let trimmed = line.trim_start();
                trimmed.starts_with("quinn ") || trimmed.starts_with("quinn=")
            })
            .expect("quinn dependency");
        assert!(quinn_line.contains("default-features = false"));
        assert!(quinn_line.contains("runtime-tokio"));
        assert!(quinn_line.contains("rustls-ring"));
        assert!(!quinn_line.contains("qlog"));
        assert!(manifest.contains("qlog = [\"quinn/qlog\"]"));
        assert!(!manifest.lines().any(|line| {
            let trimmed = line.trim();
            trimmed.starts_with("default") && trimmed.contains("qlog")
        }));
        assert!(!manifest.contains("quiche"));
        assert!(!manifest.contains("s2n-quic"));
    }

    fn assert_transport_keeps_idle_and_mtu(transport_text: &str) {
        assert!(transport_text.contains("max_idle_timeout: Some("));
        assert!(!transport_text.contains("max_idle_timeout: None"));
        assert!(transport_text.contains("initial_mtu: 1200"));
        assert!(transport_text.contains("min_mtu: 1200"));
        assert!(transport_text.contains("mtu_discovery_config: Some("));
    }

    fn collect(dir: &Path, files: &mut Vec<std::path::PathBuf>) {
        let entries = std::fs::read_dir(dir).expect("dir");
        for entry in entries {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                collect(&path, files);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                files.push(path);
            }
        }
    }

    fn strip_cfg_test(text: &str) -> String {
        let mut production = String::new();
        let mut rest = text;
        while let Some(index) = rest.find("#[cfg(test)]") {
            production.push_str(&rest[..index]);
            rest = skip_item(&rest[index + "#[cfg(test)]".len()..]);
        }
        production.push_str(rest);
        production
    }

    fn skip_item(text: &str) -> &str {
        let mut start = None;
        for (index, ch) in text.char_indices() {
            if ch == '{' {
                start = Some(index);
                break;
            }
            if ch == ';' {
                return &text[index + 1..];
            }
        }
        let Some(start) = start else {
            return "";
        };
        let mut depth = 0;
        for (index, ch) in text[start..].char_indices() {
            match ch {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        return &text[start + index + 1..];
                    }
                }
                _ => {}
            }
        }
        ""
    }
}
