//! Socket options for one kernel SCTP association.
//!
//! RFC 9260 chunks, the CRC32c checksum, and SACK stay in the kernel. This
//! module only calls `setsockopt` and `getsockopt` at level `IPPROTO_SCTP`
//! (RFC 6458). It does not build INIT, DATA, I-DATA, SACK, AUTH, ASCONF,
//! RE-CONFIG, PADDING, or FORWARD-TSN. It does not compute Adler-32
//! (RFC 3309), write `SCTP_RTOINFO`, or set SACK-IMMEDIATELY (RFC 7053).
//! Numbers are Linux `linux/sctp.h`. `SCTP_EXPLICIT_EOR` has no number in
//! that header, so it is not sent. `send` still passes `MSG_EOR`.
//! RFC 9653 zero checksum is written only for an attested DTLS lower layer,
//! and only with the option number from the platform header. DTLS records,
//! when a session asks for them, come from the `dtls` crate. This module
//! does not parse those records. Chunks stay in the kernel.

use std::{io, net::SocketAddr};

/// Extension named when this socket cannot apply it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SctpExtension {
    /// RFC 3758 and RFC 7496.
    PartialReliability,
    /// RFC 5061.
    AddressReconfiguration,
    /// RFC 6525.
    StreamReconfiguration,
    /// RFC 8260 scheduler.
    StreamScheduler,
    /// RFC 8260 I-DATA.
    UserMessageInterleaving,
    /// RFC 4820.
    PaddingChunk,
    /// RFC 8899.
    PathMtuDiscovery,
    /// RFC 7829.
    PotentiallyFailed,
    /// RFC 8087. ECNE and CWR stay in the kernel.
    ExplicitCongestionNotification,
    /// RFC 4895.
    AuthenticatedChunks,
    /// RFC 3436. `tls` stays on TCP.
    TlsOverSctp,
    /// RFC 6083.
    DtlsForSctp,
    /// RFC 8261.
    DtlsEncapsulation,
    /// RFC 6951.
    UdpEncapsulation,
    /// RFC 8841.
    SdpOfferAnswer,
    /// RFC 8850.
    ClueDataChannel,
    /// RFC 4166, RFC 4666, RFC 4233, RFC 3868, RFC 3807, and RFC 3331.
    Sigtran,
    /// RFC 6084.
    Gist,
    /// RFC 5811 and RFC 6053.
    Forces,
    /// RFC 4168 and RFC 5923.
    Sip,
    /// RFC 5043.
    DirectDataPlacement,
    /// `ws-sctp` stays `WSU2`. WebRTC PPIDs are not written.
    WebRtcDataChannel,
    /// `SCTP_SOCKOPT_PEELOFF` failed. The association stays on the shared socket.
    PeelOff,
    /// `SCTP_SNDINFO`, `SCTP_DEFAULT_SNDINFO`, or receive info was rejected.
    AncillaryData,
}

/// Whether ADD-IP runs on this association.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SctpAddressMode {
    /// One address. No `bindx`, `connectx`, or AUTH.
    Off,
    /// Try the address list. A kernel refusal keeps the first address.
    Prefer,
    /// The address list and AUTH must both succeed.
    Require,
}

/// Partial reliability policy. The JSON-RPC document path does not set a
/// per-message lifetime, retransmission limit, or priority. An explicit
/// association send copies the profile values into `sctp_prinfo`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SctpReliability {
    /// `SCTP_PR_SCTP_NONE`.
    Full,
    /// `SCTP_PR_SCTP_TTL`.
    Ttl,
    /// `SCTP_PR_SCTP_RTX`. RFC 7496.
    Retransmits,
    /// `SCTP_PR_SCTP_PRIO`. RFC 7496. Zero is the highest priority.
    Priority,
}

/// RFC 8260 scheduler. `SCTP_SS_FCFS` is 0 in `linux/sctp.h`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SctpScheduler {
    /// `SCTP_SS_FCFS`.
    Fcfs,
    /// `SCTP_SS_PRIO`.
    Priority,
    /// `SCTP_SS_RR`.
    RoundRobin,
    /// `SCTP_SS_FC`.
    FairCapacity,
    /// `SCTP_SS_WFQ`.
    WeightedFairQueue,
}

/// RFC 6458 socket style. `OneToOne` stays the default.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SctpSocketStyle {
    /// `SOCK_STREAM`. `accept` returns one association.
    OneToOne,
    /// `SOCK_SEQPACKET`. Associations arrive through `recvmsg`.
    OneToMany,
}

/// Attested lower layer for RFC 9653.
///
/// [`SctpLowerLayer::Dtls`] means a lower layer already protects the packet
/// (RFC 8261). The flag alone does not build DTLS and does not remove
/// `DtlsForSctp` or `DtlsEncapsulation` from the socket report. Those names
/// leave only after [`crate::DtlsSctpSession`] finishes the matching
/// handshake. Records come from the `dtls` crate. This module does not
/// parse them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SctpLowerLayer {
    /// No attested lower layer.
    #[default]
    None,
    /// The caller already protects this socket with DTLS.
    Dtls,
}

/// How a one-to-many listener hands an association to a session.
///
/// Ignored for [`SctpSocketStyle::OneToOne`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SctpManyDelivery {
    /// `SCTP_SOCKOPT_PEELOFF` on `SCTP_COMM_UP`, then the one-to-one frame.
    PeelOff,
    /// One `recvmsg` loop on the shared socket, demuxed by association id.
    Shared,
}

/// Options applied before `connect` or `listen`. The AUTH key is a separate argument.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SctpProfile {
    /// `SCTP_NODELAY`.
    pub no_delay: bool,
    /// `sinit_num_ostreams`. Documents still go out on stream 0.
    pub outbound_streams: u16,
    /// `sinit_max_instreams`.
    pub inbound_streams: u16,
    /// RFC 3758 policy installed with `SCTP_DEFAULT_PRINFO`.
    pub reliability: SctpReliability,
    /// RFC 5061.
    pub addresses: SctpAddressMode,
    /// RFC 8260.
    pub scheduler: SctpScheduler,
    /// `SCTP_INTERLEAVING_SUPPORTED` and `SCTP_FRAGMENT_INTERLEAVE`.
    pub interleaving: bool,
    /// RFC 7829. `true` keeps `spt_pathpfthld` at least 1.
    pub potentially_failed: bool,
    /// RFC 9653. `true` needs [`SctpLowerLayer::Dtls`] and the platform option.
    pub zero_checksum: bool,
    /// Attested lower layer. The default is [`SctpLowerLayer::None`].
    pub lower_layer: SctpLowerLayer,
    /// RFC 6951. `None` leaves the association as bare SCTP.
    pub udp_encapsulation_port: Option<u16>,
    /// `SOCK_STREAM` or `SOCK_SEQPACKET`. Default is one-to-one.
    pub style: SctpSocketStyle,
    /// Peel-off or a shared socket. One-to-one does not apply this.
    pub delivery: SctpManyDelivery,
    /// `SCTP_AUTOCLOSE` seconds. Only one-to-many. `None` writes 0.
    pub autoclose: Option<u32>,
    /// `SCTP_PR_SCTP_TTL` lifetime. `None` keeps the 1 ms floor.
    pub ttl_ms: Option<u32>,
    /// `SCTP_PR_SCTP_RTX` limit. `None` keeps 0.
    pub retransmit_limit: Option<u32>,
    /// `SCTP_PR_SCTP_PRIO` value. Zero is the highest priority.
    pub priority_value: u32,
    /// `SCTP_STREAM_SCHEDULER_VALUE` for stream 0. Zero is not written.
    pub scheduler_value: u16,
}

impl Default for SctpProfile {
    fn default() -> Self {
        Self {
            no_delay: true,
            outbound_streams: 1,
            inbound_streams: 1,
            reliability: SctpReliability::Full,
            addresses: SctpAddressMode::Off,
            scheduler: SctpScheduler::Fcfs,
            interleaving: false,
            potentially_failed: true,
            zero_checksum: false,
            lower_layer: SctpLowerLayer::None,
            udp_encapsulation_port: None,
            style: SctpSocketStyle::OneToOne,
            delivery: SctpManyDelivery::PeelOff,
            autoclose: None,
            ttl_ms: None,
            retransmit_limit: None,
            priority_value: 0,
            scheduler_value: 0,
        }
    }
}

/// Shared key for RFC 4895. It is not a field of [`SctpProfile`].
pub struct SctpAuthKey {
    bytes: Vec<u8>,
}

impl SctpAuthKey {
    /// Store `bytes`. [`Debug`] prints `<redacted>` and does not include them.
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self {
            bytes: bytes.into(),
        }
    }

    fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    fn is_present(&self) -> bool {
        !self.bytes.is_empty()
    }
}

impl std::fmt::Debug for SctpAuthKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("<redacted>")
    }
}

/// Which end `apply_sctp_profile` is configuring.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SctpSocketEnd {
    /// `SCTP_SOCKOPT_BINDX_ADD` for addresses after the first.
    Listener,
    /// `SCTP_SOCKOPT_CONNECTX3` for the whole peer list.
    Client,
}

/// Snapshot read back from an open socket. Fields stay private.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SctpSocketReport {
    no_delay: bool,
    outbound_streams: u16,
    inbound_streams: u16,
    reliability: SctpReliability,
    addresses: SctpAddressMode,
    scheduler: SctpScheduler,
    interleaving: bool,
    potentially_failed: bool,
    ecn: bool,
    udp_encapsulation: bool,
    authentication: bool,
    style: SctpSocketStyle,
    delivery: SctpManyDelivery,
    unsupported: Vec<SctpExtension>,
    handshake_started: bool,
}

const FIXED_UNSUPPORTED: [SctpExtension; 11] = [
    SctpExtension::TlsOverSctp,
    SctpExtension::DtlsForSctp,
    SctpExtension::DtlsEncapsulation,
    SctpExtension::SdpOfferAnswer,
    SctpExtension::ClueDataChannel,
    SctpExtension::Sigtran,
    SctpExtension::Gist,
    SctpExtension::Forces,
    SctpExtension::Sip,
    SctpExtension::DirectDataPlacement,
    SctpExtension::WebRtcDataChannel,
];

impl SctpSocketReport {
    fn seed(profile: &SctpProfile) -> Self {
        Self {
            no_delay: profile.no_delay,
            outbound_streams: profile.outbound_streams,
            inbound_streams: profile.inbound_streams,
            reliability: profile.reliability,
            addresses: SctpAddressMode::Off,
            scheduler: profile.scheduler,
            interleaving: false,
            potentially_failed: profile.potentially_failed,
            ecn: false,
            udp_encapsulation: false,
            authentication: false,
            style: profile.style,
            delivery: profile.delivery,
            unsupported: FIXED_UNSUPPORTED.to_vec(),
            handshake_started: false,
        }
    }

    /// `SCTP_NODELAY` read back from the socket.
    pub fn no_delay(&self) -> bool {
        self.no_delay
    }

    /// Outbound streams requested through `SCTP_INITMSG`.
    pub fn outbound_streams(&self) -> u16 {
        self.outbound_streams
    }

    /// Inbound streams requested through `SCTP_INITMSG`.
    pub fn inbound_streams(&self) -> u16 {
        self.inbound_streams
    }

    /// Partial reliability policy the kernel kept.
    pub fn reliability(&self) -> SctpReliability {
        self.reliability
    }

    /// Address mode that stayed on this socket.
    pub fn addresses(&self) -> SctpAddressMode {
        self.addresses
    }

    /// Scheduler the kernel kept. A missing option leaves FCFS.
    pub fn scheduler(&self) -> SctpScheduler {
        self.scheduler
    }

    /// User-message interleaving level is above 0.
    pub fn interleaving(&self) -> bool {
        self.interleaving
    }

    /// RFC 7829 threshold is active on this socket.
    pub fn potentially_failed(&self) -> bool {
        self.potentially_failed
    }

    /// `SCTP_ECN_SUPPORTED` read from the socket. `false` before that read.
    pub fn ecn(&self) -> bool {
        self.ecn
    }

    /// `SCTP_REMOTE_UDP_ENCAPS_PORT` was accepted.
    pub fn udp_encapsulation(&self) -> bool {
        self.udp_encapsulation
    }

    /// The AUTH key was installed for ASCONF.
    pub fn authentication(&self) -> bool {
        self.authentication
    }

    /// Socket style this report was built for.
    pub fn style(&self) -> SctpSocketStyle {
        self.style
    }

    /// One-to-many delivery. One-to-one does not apply it.
    pub fn delivery(&self) -> SctpManyDelivery {
        self.delivery
    }

    /// Snapshot of a peeled association. Further peel-off is rejected.
    pub(crate) fn peeled(&self) -> Self {
        let mut clone = self.clone();
        clone.style = SctpSocketStyle::OneToOne;
        clone
    }

    /// Extensions this association did not apply.
    pub fn unsupported(&self) -> &[SctpExtension] {
        &self.unsupported
    }

    pub(crate) fn handshake_started(&self) -> bool {
        self.handshake_started
    }

    pub(crate) fn push(&mut self, extension: SctpExtension) {
        if !self.unsupported.contains(&extension) {
            self.unsupported.push(extension);
        }
    }

    /// Drop one finished DTLS mode from this connection.
    ///
    /// Only [`SctpExtension::DtlsForSctp`] and
    /// [`SctpExtension::DtlsEncapsulation`] can leave. Any other extension
    /// stays. A profile flag does not call this.
    pub(crate) fn complete_dtls(&mut self, extension: SctpExtension) {
        if !matches!(
            extension,
            SctpExtension::DtlsForSctp | SctpExtension::DtlsEncapsulation
        ) {
            return;
        }
        self.unsupported.retain(|name| *name != extension);
    }

    /// Eleven-name report. No socket is opened.
    pub(crate) fn seeded() -> Self {
        Self::seed(&SctpProfile::default())
    }
}

enum Screen {
    Single { mark_reconfiguration: bool },
    Multi { mode: SctpAddressMode },
}

/// Existing refusal for `zero_checksum` without an attested lower layer.
pub(crate) const ZERO_CHECKSUM_NEEDS_LOWER_LAYER: &str =
    "SCTP zero checksum needs a lower layer that already protects the packet";

/// The platform header has no `SCTP_ACCEPT_ZERO_CHECKSUM` macro.
pub(crate) const ZERO_CHECKSUM_OPTION_ABSENT: &str =
    "SCTP zero checksum option is absent from the platform header";

/// The kernel rejected write-only `SCTP_ACCEPT_ZERO_CHECKSUM`.
pub(crate) const ZERO_CHECKSUM_OPTION_REJECTED: &str = "SCTP zero checksum option was rejected";

/// RFC 9653 EDMID for SCTP over DTLS.
///
/// EDMID 0 does not enable the option. The option number is not assigned here.
const SCTP_OVER_DTLS_EDMID: u32 = 1;

/// Option number of `SCTP_ACCEPT_ZERO_CHECKSUM` from the platform header.
///
/// `None` means the header has no macro. This crate does not pick a number.
pub(crate) fn accept_zero_checksum_option() -> Option<i32> {
    let text = option_env!("JSON_RPC_2_SCTP_ACCEPT_ZERO_CHECKSUM")?;
    let number = text.parse::<i32>().ok()?;
    (number > 0).then_some(number)
}

fn zero_checksum_needs_lower_layer() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, ZERO_CHECKSUM_NEEDS_LOWER_LAYER)
}

fn zero_checksum_option_absent() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, ZERO_CHECKSUM_OPTION_ABSENT)
}

pub(crate) fn zero_checksum_rejected(error: io::Error) -> io::Error {
    io::Error::new(error.kind(), ZERO_CHECKSUM_OPTION_REJECTED)
}

/// Refuse a zero checksum that must not reach `setsockopt`.
///
/// `zero_checksum: false` is accepted. `true` without
/// [`SctpLowerLayer::Dtls`] returns [`ZERO_CHECKSUM_NEEDS_LOWER_LAYER`].
/// `true` with that layer and no platform macro returns
/// [`ZERO_CHECKSUM_OPTION_ABSENT`]. This does not open a socket, assign an
/// option number, or write EDMID 0. When the macro is present the result is
/// `Ok(())` and the only writer remains [`apply_sctp_profile`] on a kernel fd.
pub(crate) fn request_zero_checksum(profile: &SctpProfile) -> io::Result<()> {
    if !profile.zero_checksum {
        return Ok(());
    }
    if profile.lower_layer != SctpLowerLayer::Dtls {
        return Err(zero_checksum_needs_lower_layer());
    }
    if accept_zero_checksum_option().is_none() {
        return Err(zero_checksum_option_absent());
    }
    Ok(())
}

/// Reject a profile that must not reach `socket(2)`.
///
/// `zero_checksum` without [`SctpLowerLayer::Dtls`], a zero checksum whose
/// option macro is absent, an AUTH key with [`SctpAddressMode::Off`], and
/// [`SctpAddressMode::Require`] without two addresses and a key fail here.
/// [`SctpAddressMode::Prefer`] with a short list or no key is accepted and
/// recorded as [`SctpExtension::AddressReconfiguration`] on the seed report.
pub(crate) fn gate_sctp_profile(
    profile: &SctpProfile,
    addresses: &[SocketAddr],
    key: Option<&SctpAuthKey>,
) -> io::Result<SctpSocketReport> {
    request_zero_checksum(profile)?;
    if addresses.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "SCTP address list is empty",
        ));
    }
    let mut report = SctpSocketReport::seed(profile);
    if let Screen::Single {
        mark_reconfiguration: true,
    } = decide(profile, addresses, key)?
    {
        report.push(SctpExtension::AddressReconfiguration);
    }
    Ok(report)
}

fn decide(
    profile: &SctpProfile,
    addresses: &[SocketAddr],
    key: Option<&SctpAuthKey>,
) -> io::Result<Screen> {
    let key_present = key.is_some_and(SctpAuthKey::is_present);
    if profile.addresses == SctpAddressMode::Off && key.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "SCTP AUTH key requires address reconfiguration",
        ));
    }
    let multi_ready = addresses.len() >= 2 && key_present;
    match profile.addresses {
        SctpAddressMode::Off => Ok(Screen::Single {
            mark_reconfiguration: false,
        }),
        SctpAddressMode::Require if !multi_ready => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "SCTP Require needs two addresses and an AUTH key",
        )),
        SctpAddressMode::Prefer if !multi_ready => Ok(Screen::Single {
            mark_reconfiguration: true,
        }),
        SctpAddressMode::Prefer => Ok(Screen::Multi {
            mode: SctpAddressMode::Prefer,
        }),
        SctpAddressMode::Require => Ok(Screen::Multi {
            mode: SctpAddressMode::Require,
        }),
    }
}

/// Apply `profile` to an open one-to-one socket and read the options back.
///
/// Call this before `connect` or `listen`. A missing option is recorded on
/// the report. `Ttl`, `Retransmits`, or `Priority` without partial reliability,
/// a UDP encapsulation port the kernel rejects, and [`SctpAddressMode::Require`]
/// when `bindx`, `connectx`, or AUTH fails all return before the association
/// is used. The kernel still builds every SCTP chunk.
///
/// # Errors
///
/// [`std::io::Error`] when the profile is rejected before the socket options,
/// or when a required option or `Require` reconfiguration fails.
pub fn apply_sctp_profile(
    socket: &socket2::Socket,
    profile: &SctpProfile,
    end: SctpSocketEnd,
    addresses: &[SocketAddr],
    key: Option<&SctpAuthKey>,
) -> io::Result<SctpSocketReport> {
    let mut report = gate_sctp_profile(profile, addresses, key)?;
    #[cfg(unix)]
    {
        apply_options(socket, profile, end, addresses, key, &mut report)?;
    }
    #[cfg(not(unix))]
    {
        let _ = (socket, end);
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "SCTP is not available",
        ));
    }
    Ok(report)
}

// linux/sctp.h has no SCTP_EXPLICIT_EOR. MSG_EOR on send ends the record.
#[cfg(unix)]
fn apply_options(
    socket: &socket2::Socket,
    profile: &SctpProfile,
    end: SctpSocketEnd,
    addresses: &[SocketAddr],
    key: Option<&SctpAuthKey>,
    report: &mut SctpSocketReport,
) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    let fd = socket.as_raw_fd();
    apply_zero_checksum(fd, profile)?;
    if set_int(fd, SCTP_NODELAY, i32::from(profile.no_delay)).is_ok() {
        if let Ok(value) = get_int(fd, SCTP_NODELAY) {
            report.no_delay = value != 0;
        }
    } else {
        report.no_delay = false;
    }
    // SCTP_DISABLE_FRAGMENTS stays off. SCTP_MAXSEG 0 keeps the kernel PMTU.
    let _ = set_assoc(fd, SCTP_MAXSEG, 0);
    apply_initmsg(fd, profile, report);
    apply_reliability(fd, profile, report)?;
    apply_scheduler(fd, profile, report);
    apply_interleaving(fd, profile, report);
    if let Some(port) = profile.udp_encapsulation_port {
        set_udp_port(fd, port)?;
        report.udp_encapsulation = true;
    }
    if get_assoc(fd, SCTP_RECONFIG_SUPPORTED).is_err() {
        report.push(SctpExtension::StreamReconfiguration);
    }
    if get_probe_interval(fd).is_err() {
        report.push(SctpExtension::PaddingChunk);
        report.push(SctpExtension::PathMtuDiscovery);
    }
    // RFC 7765, RFC 5827, RFC 4138, RFC 3708, and RFC 6633 stay in the kernel.
    // SCTP_RTOINFO (0) is not written. RFC 7605 adds no port of its own.
    // RESET_STREAMS, RESET_ASSOC, and ADD_STREAMS stay off this path.
    apply_style_options(fd, profile, report)?;
    apply_potentially_failed(fd, profile, report);
    apply_ecn(fd, report);
    match decide(profile, addresses, key)? {
        Screen::Single { .. } => Ok(()),
        Screen::Multi { mode } => apply_addresses(fd, end, addresses, key, mode, report),
    }
}

#[cfg(unix)]
fn apply_zero_checksum(fd: i32, profile: &SctpProfile) -> io::Result<()> {
    if !profile.zero_checksum {
        return Ok(());
    }
    if profile.lower_layer != SctpLowerLayer::Dtls {
        return Err(zero_checksum_needs_lower_layer());
    }
    // Write-only. The kernel builds parameter 0x8001. INIT, COOKIE-ECHO,
    // ASCONF, and the OOTB response stay CRC32c in the kernel. EDMID 0 is
    // not written. checksum_disable is not written.
    let Some(option) = accept_zero_checksum_option() else {
        return Err(zero_checksum_option_absent());
    };
    set_ref(fd, option, &SCTP_OVER_DTLS_EDMID).map_err(zero_checksum_rejected)
}

#[cfg(unix)]
fn apply_initmsg(fd: i32, profile: &SctpProfile, report: &mut SctpSocketReport) {
    let init = InitMsg {
        num_ostreams: profile.outbound_streams,
        max_instreams: profile.inbound_streams,
        max_attempts: 0,
        max_init_timeo: 0,
    };
    if set_ref(fd, SCTP_INITMSG, &init).is_err() {
        return;
    }
    let mut read_back = InitMsg {
        num_ostreams: 0,
        max_instreams: 0,
        max_attempts: 0,
        max_init_timeo: 0,
    };
    if get_ref(fd, SCTP_INITMSG, &mut read_back).is_ok() {
        report.outbound_streams = read_back.num_ostreams;
        report.inbound_streams = read_back.max_instreams;
    }
}

#[cfg(unix)]
fn apply_reliability(
    fd: i32,
    profile: &SctpProfile,
    report: &mut SctpSocketReport,
) -> io::Result<()> {
    let supported = get_assoc(fd, SCTP_PR_SUPPORTED).ok();
    let full = profile.reliability == SctpReliability::Full;
    if supported.is_none() || (supported == Some(0) && !full) {
        if full {
            report.push(SctpExtension::PartialReliability);
            report.reliability = SctpReliability::Full;
            return Ok(());
        }
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "SCTP partial reliability is not available",
        ));
    }
    let (policy, value) = pr_policy_for(profile);
    let info = DefaultPrinfo {
        pr_assoc_id: SCTP_FUTURE_ASSOC,
        pr_value: value,
        pr_policy: policy,
    };
    if set_ref(fd, SCTP_DEFAULT_PRINFO, &info).is_err() {
        if full {
            report.push(SctpExtension::PartialReliability);
            report.reliability = SctpReliability::Full;
            return Ok(());
        }
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "SCTP partial reliability is not available",
        ));
    }
    let mut read_back = DefaultPrinfo {
        pr_assoc_id: SCTP_FUTURE_ASSOC,
        pr_value: 0,
        pr_policy: 0,
    };
    if get_ref(fd, SCTP_DEFAULT_PRINFO, &mut read_back).is_ok() {
        report.reliability = reliability_from(read_back.pr_policy);
    }
    Ok(())
}

#[cfg(test)]
fn pr_policy(reliability: SctpReliability) -> (u16, u32) {
    let profile = SctpProfile {
        reliability,
        ..SctpProfile::default()
    };
    pr_policy_for(&profile)
}

pub(crate) fn pr_policy_for(profile: &SctpProfile) -> (u16, u32) {
    match profile.reliability {
        SctpReliability::Full => (SCTP_PR_SCTP_NONE, 0),
        // Linux arms the TTL timer only when the lifetime is non-zero, and
        // abandons an RTX message once `sent_count` exceeds the limit.
        // `u32::MAX` never reaches either check. Empty profile fields keep
        // the floors. A set field replaces the floor.
        SctpReliability::Ttl => (
            SCTP_PR_SCTP_TTL,
            profile.ttl_ms.unwrap_or(SCTP_PR_TTL_FLOOR_MS),
        ),
        SctpReliability::Retransmits => (
            SCTP_PR_SCTP_RTX,
            profile.retransmit_limit.unwrap_or(SCTP_PR_RTX_FLOOR),
        ),
        // RFC 7496: zero is the highest priority.
        SctpReliability::Priority => (SCTP_PR_SCTP_PRIO, profile.priority_value),
    }
}

fn reliability_from(policy: u16) -> SctpReliability {
    match policy & SCTP_PR_SCTP_MASK {
        SCTP_PR_SCTP_TTL => SctpReliability::Ttl,
        SCTP_PR_SCTP_RTX => SctpReliability::Retransmits,
        SCTP_PR_SCTP_PRIO => SctpReliability::Priority,
        _ => SctpReliability::Full,
    }
}

#[cfg(unix)]
fn apply_scheduler(fd: i32, profile: &SctpProfile, report: &mut SctpSocketReport) {
    let value = scheduler_value(profile.scheduler);
    if set_assoc(fd, SCTP_STREAM_SCHEDULER, value).is_err() {
        report.scheduler = SctpScheduler::Fcfs;
        if profile.scheduler != SctpScheduler::Fcfs {
            report.push(SctpExtension::StreamScheduler);
        }
        return;
    }
    match get_assoc(fd, SCTP_STREAM_SCHEDULER) {
        Ok(read_back) => report.scheduler = scheduler_from(read_back),
        Err(_) => report.scheduler = profile.scheduler,
    }
    apply_scheduler_value(fd, profile, report);
}

fn scheduler_value(scheduler: SctpScheduler) -> u32 {
    match scheduler {
        SctpScheduler::Fcfs => SCTP_SS_FCFS,
        SctpScheduler::Priority => SCTP_SS_PRIO,
        SctpScheduler::RoundRobin => SCTP_SS_RR,
        SctpScheduler::FairCapacity => SCTP_SS_FC,
        SctpScheduler::WeightedFairQueue => SCTP_SS_WFQ,
    }
}

fn scheduler_from(value: u32) -> SctpScheduler {
    match value {
        SCTP_SS_PRIO => SctpScheduler::Priority,
        SCTP_SS_RR => SctpScheduler::RoundRobin,
        SCTP_SS_FC => SctpScheduler::FairCapacity,
        SCTP_SS_WFQ => SctpScheduler::WeightedFairQueue,
        _ => SctpScheduler::Fcfs,
    }
}

#[cfg(unix)]
fn apply_interleaving(fd: i32, profile: &SctpProfile, report: &mut SctpSocketReport) {
    // Level 2 is required before SCTP_INTERLEAVING_SUPPORTED. The kernel
    // returns EPERM while fragmented interleave is still 0, and it clears
    // interleaving again when the level returns to 0.
    let level = fragment_interleave_for(profile.style, profile.interleaving);
    let fragment = set_int(fd, SCTP_FRAGMENT_INTERLEAVE, level);
    let interleave = set_assoc(
        fd,
        SCTP_INTERLEAVING_SUPPORTED,
        u32::from(profile.interleaving),
    );
    if fragment.is_ok() && interleave.is_ok() {
        report.interleaving = profile.interleaving;
        return;
    }
    if profile.interleaving {
        // User-message interleaving was refused. One-to-many keeps association
        // interleave at level 1. One-to-one returns to level 0. The default
        // profile never enters this branch: it already wrote level 1 or 0.
        let fallback = fragment_interleave_fallback(profile.style);
        let _ = set_int(fd, SCTP_FRAGMENT_INTERLEAVE, fallback);
        let _ = set_assoc(fd, SCTP_INTERLEAVING_SUPPORTED, 0);
        report.push(SctpExtension::UserMessageInterleaving);
    }
    report.interleaving = false;
}

/// RFC 8260 user-message interleaving is level 2.
/// Level 1 only mixes associations on a one-to-many socket.
fn fragment_interleave_level(interleaving: bool) -> i32 {
    if interleaving { 2 } else { 0 }
}

/// Level written when `interleaving: true` is rejected.
///
/// One-to-many stays at association interleave. One-to-one returns to a
/// single ordered record. This is not the default-profile write.
pub(crate) fn fragment_interleave_fallback(style: SctpSocketStyle) -> i32 {
    fragment_interleave_for(style, false)
}

pub(crate) fn fragment_interleave_for(style: SctpSocketStyle, interleaving: bool) -> i32 {
    match style {
        SctpSocketStyle::OneToOne => fragment_interleave_level(interleaving),
        // A one-to-many listener interleaves associations at level 1 until
        // the profile asks for user-message interleaving.
        SctpSocketStyle::OneToMany => {
            if interleaving {
                2
            } else {
                1
            }
        }
    }
}

/// Peel-off is a one-to-many operation. One-to-one fails before a syscall.
pub(crate) fn ensure_many_peel_off(style: SctpSocketStyle) -> io::Result<()> {
    if style == SctpSocketStyle::OneToOne {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "SCTP peel-off requires one-to-many",
        ));
    }
    Ok(())
}

#[cfg(unix)]
fn apply_addresses(
    fd: i32,
    end: SctpSocketEnd,
    addresses: &[SocketAddr],
    key: Option<&SctpAuthKey>,
    mode: SctpAddressMode,
    report: &mut SctpSocketReport,
) -> io::Result<()> {
    let Some(key) = key.filter(|key| key.is_present()) else {
        return reconfiguration_failed(mode, report, true);
    };
    if install_auth(fd, key).is_err() {
        return reconfiguration_failed(mode, report, true);
    }
    if end == SctpSocketEnd::Listener
        && addresses
            .first()
            .is_some_and(|address| address.ip().is_unspecified())
    {
        // A specific address does not need this. Failure here does not fail Require.
        let _ = set_int(fd, SCTP_AUTO_ASCONF, 1);
    }
    let added = match end {
        SctpSocketEnd::Listener => bindx_add(fd, &addresses[1..]),
        SctpSocketEnd::Client => connectx(fd, addresses),
    };
    if added.is_err() {
        return reconfiguration_failed(mode, report, false);
    }
    report.addresses = mode;
    report.authentication = true;
    report.handshake_started = end == SctpSocketEnd::Client;
    Ok(())
}

fn reconfiguration_failed(
    mode: SctpAddressMode,
    report: &mut SctpSocketReport,
    key_failed: bool,
) -> io::Result<()> {
    if mode == SctpAddressMode::Require {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "SCTP address reconfiguration was rejected",
        ));
    }
    report.addresses = SctpAddressMode::Off;
    report.authentication = false;
    report.handshake_started = false;
    report.push(SctpExtension::AddressReconfiguration);
    if key_failed {
        report.push(SctpExtension::AuthenticatedChunks);
    }
    Ok(())
}

#[cfg(unix)]
fn install_auth(fd: i32, key: &SctpAuthKey) -> io::Result<()> {
    set_assoc(fd, SCTP_AUTH_SUPPORTED, 1)?;
    set_auth_key(fd, key)?;
    // Key 0 is empty and stays active until this call. RFC 5062 then signs
    // ASCONF with the shared secret instead of that empty key.
    set_active_auth_key(fd)?;
    set_auth_chunk(fd, ASCONF_CHUNK)?;
    set_auth_chunk(fd, ASCONF_ACK_CHUNK)?;
    Ok(())
}

#[cfg(unix)]
fn apply_style_options(
    fd: i32,
    profile: &SctpProfile,
    report: &mut SctpSocketReport,
) -> io::Result<()> {
    apply_default_sndinfo(fd, report);
    apply_recvinfo(fd, profile, report)?;
    if profile.style == SctpSocketStyle::OneToMany {
        subscribe_events(fd)?;
        apply_autoclose(fd, profile.autoclose)?;
    }
    // Failure leaves the kernel default. A default connect still proceeds.
    let _ = set_assoc(fd, SCTP_ENABLE_STREAM_RESET, SCTP_ENABLE_STRRESET_MASK);
    Ok(())
}

#[cfg(unix)]
fn apply_default_sndinfo(fd: i32, report: &mut SctpSocketReport) {
    let info = SndInfo {
        sid: 0,
        flags: 0,
        ppid: 0,
        context: 0,
        assoc_id: SCTP_FUTURE_ASSOC,
    };
    if set_ref(fd, SCTP_DEFAULT_SNDINFO, &info).is_err() {
        report.push(SctpExtension::AncillaryData);
    }
}

#[cfg(unix)]
fn apply_recvinfo(fd: i32, profile: &SctpProfile, report: &mut SctpSocketReport) -> io::Result<()> {
    let rcv = set_int(fd, SCTP_RECVRCVINFO, 1);
    let nxt = set_int(fd, SCTP_RECVNXTINFO, 1);
    if rcv.is_ok() && nxt.is_ok() {
        return Ok(());
    }
    if profile.style == SctpSocketStyle::OneToMany {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "SCTP association id is not available",
        ));
    }
    report.push(SctpExtension::AncillaryData);
    Ok(())
}

#[cfg(unix)]
fn subscribe_events(fd: i32) -> io::Result<()> {
    for kind in MANY_EVENTS {
        let event = SctpEvent {
            assoc_id: SCTP_FUTURE_ASSOC,
            se_type: kind,
            se_on: 1,
            pad: 0,
        };
        let _ = (event.assoc_id, event.se_type, event.se_on, event.pad);
        if set_ref(fd, SCTP_EVENT, &event).is_err() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "SCTP event subscription was rejected",
            ));
        }
    }
    Ok(())
}

#[cfg(unix)]
fn apply_autoclose(fd: i32, seconds: Option<u32>) -> io::Result<()> {
    let value = i32::try_from(seconds.unwrap_or(0))
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "SCTP autoclose is too large"))?;
    if set_int(fd, SCTP_AUTOCLOSE, value).is_err() && seconds.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "SCTP autoclose was rejected",
        ));
    }
    Ok(())
}

#[cfg(unix)]
fn apply_scheduler_value(fd: i32, profile: &SctpProfile, report: &mut SctpSocketReport) {
    let weighted = matches!(
        profile.scheduler,
        SctpScheduler::Priority | SctpScheduler::WeightedFairQueue
    );
    if profile.scheduler_value == 0 || !weighted {
        return;
    }
    let value = StreamValue {
        assoc_id: SCTP_FUTURE_ASSOC,
        stream_id: 0,
        stream_value: profile.scheduler_value,
    };
    let _ = (value.assoc_id, value.stream_id, value.stream_value);
    if set_ref(fd, SCTP_STREAM_SCHEDULER_VALUE, &value).is_err() {
        report.push(SctpExtension::StreamScheduler);
    }
}

#[cfg(unix)]
pub(crate) fn tune_accepted_association(
    socket: &socket2::Socket,
    no_delay: bool,
    interleaving: bool,
) {
    use std::os::fd::AsRawFd;
    let fd = socket.as_raw_fd();
    let _ = set_int(fd, SCTP_NODELAY, i32::from(no_delay));
    // After peel-off the association is one-to-one: level 0 or 2.
    // Setting 0 is not recorded when it fails.
    let level = fragment_interleave_level(interleaving);
    let _ = set_int(fd, SCTP_FRAGMENT_INTERLEAVE, level);
    if interleaving {
        let _ = set_assoc(fd, SCTP_INTERLEAVING_SUPPORTED, 1);
    }
}

#[cfg(not(unix))]
pub(crate) fn tune_accepted_association(
    _socket: &socket2::Socket,
    _no_delay: bool,
    _interleaving: bool,
) {
}

const SCTP_INITMSG: i32 = 2;
const SCTP_NODELAY: i32 = 3;
const SCTP_AUTOCLOSE: i32 = 4;
const SCTP_SET_PEER_PRIMARY_ADDR: i32 = 5;
const SCTP_PRIMARY_ADDR: i32 = 6;
const SCTP_MAXSEG: i32 = 13;
const SCTP_STATUS: i32 = 14;
const SCTP_GET_PEER_ADDR_INFO: i32 = 15;
const SCTP_FRAGMENT_INTERLEAVE: i32 = 18;
const SCTP_MAX_BURST: i32 = 20;
const SCTP_AUTH_CHUNK: i32 = 21;
const SCTP_AUTH_KEY: i32 = 23;
const SCTP_AUTH_ACTIVE_KEY: i32 = 24;
const SCTP_GET_ASSOC_ID_LIST: i32 = 29;
const SCTP_AUTO_ASCONF: i32 = 30;
const SCTP_PEER_ADDR_THLDS: i32 = 31;
const SCTP_RECVRCVINFO: i32 = 32;
const SCTP_RECVNXTINFO: i32 = 33;
const SCTP_DEFAULT_SNDINFO: i32 = 34;
const SCTP_SOCKOPT_BINDX_ADD: i32 = 100;
const SCTP_SOCKOPT_BINDX_REM: i32 = 101;
const SCTP_SOCKOPT_PEELOFF: i32 = 102;
const SCTP_GET_PEER_ADDRS: i32 = 108;
const SCTP_GET_LOCAL_ADDRS: i32 = 109;
const SCTP_SOCKOPT_CONNECTX3: i32 = 111;
const SCTP_PR_SUPPORTED: i32 = 113;
const SCTP_DEFAULT_PRINFO: i32 = 114;
const SCTP_RECONFIG_SUPPORTED: i32 = 117;
const SCTP_ENABLE_STREAM_RESET: i32 = 118;
const SCTP_RESET_STREAMS: i32 = 119;
const SCTP_RESET_ASSOC: i32 = 120;
const SCTP_ADD_STREAMS: i32 = 121;
const SCTP_STREAM_SCHEDULER: i32 = 123;
const SCTP_STREAM_SCHEDULER_VALUE: i32 = 124;
const SCTP_INTERLEAVING_SUPPORTED: i32 = 125;
const SCTP_EVENT: i32 = 127;
const SCTP_AUTH_SUPPORTED: i32 = 129;
const SCTP_ECN_SUPPORTED: i32 = 130;
const SCTP_REMOTE_UDP_ENCAPS_PORT: i32 = 132;
const SCTP_PLPMTUD_PROBE_INTERVAL: i32 = 133;

const SCTP_ENABLE_STRRESET_MASK: u32 = 0x07;
const SCTP_STREAM_RESET_INCOMING: u16 = 0x01;
const SCTP_STREAM_RESET_OUTGOING: u16 = 0x02;

/// Linux `MSG_NOTIFICATION`. libc on this host does not export it.
pub(crate) const MSG_NOTIFICATION: i32 = 0x8000;

pub(crate) const SCTP_SN_TYPE_BASE: u16 = 1 << 15;
pub(crate) const SCTP_ASSOC_CHANGE: u16 = SCTP_SN_TYPE_BASE + 1;
pub(crate) const SCTP_PEER_ADDR_CHANGE: u16 = SCTP_SN_TYPE_BASE + 2;
pub(crate) const SCTP_SEND_FAILED: u16 = SCTP_SN_TYPE_BASE + 3;
pub(crate) const SCTP_REMOTE_ERROR: u16 = SCTP_SN_TYPE_BASE + 4;
pub(crate) const SCTP_SHUTDOWN_EVENT: u16 = SCTP_SN_TYPE_BASE + 5;
pub(crate) const SCTP_PARTIAL_DELIVERY_EVENT: u16 = SCTP_SN_TYPE_BASE + 6;
pub(crate) const SCTP_ADAPTATION_INDICATION: u16 = SCTP_SN_TYPE_BASE + 7;
pub(crate) const SCTP_AUTHENTICATION_EVENT: u16 = SCTP_SN_TYPE_BASE + 8;
pub(crate) const SCTP_SENDER_DRY_EVENT: u16 = SCTP_SN_TYPE_BASE + 9;
pub(crate) const SCTP_STREAM_RESET_EVENT: u16 = SCTP_SN_TYPE_BASE + 10;
pub(crate) const SCTP_ASSOC_RESET_EVENT: u16 = SCTP_SN_TYPE_BASE + 11;
pub(crate) const SCTP_STREAM_CHANGE_EVENT: u16 = SCTP_SN_TYPE_BASE + 12;
pub(crate) const SCTP_SEND_FAILED_EVENT: u16 = SCTP_SN_TYPE_BASE + 13;

const MANY_EVENTS: [u16; 13] = [
    SCTP_ASSOC_CHANGE,
    SCTP_PEER_ADDR_CHANGE,
    SCTP_REMOTE_ERROR,
    SCTP_SEND_FAILED,
    SCTP_SHUTDOWN_EVENT,
    SCTP_PARTIAL_DELIVERY_EVENT,
    SCTP_ADAPTATION_INDICATION,
    SCTP_AUTHENTICATION_EVENT,
    SCTP_SENDER_DRY_EVENT,
    SCTP_STREAM_RESET_EVENT,
    SCTP_ASSOC_RESET_EVENT,
    SCTP_STREAM_CHANGE_EVENT,
    SCTP_SEND_FAILED_EVENT,
];

pub(crate) const SCTP_COMM_UP: u16 = 0;
pub(crate) const SCTP_COMM_LOST: u16 = 1;
pub(crate) const SCTP_RESTART: u16 = 2;
pub(crate) const SCTP_SHUTDOWN_COMP: u16 = 3;
pub(crate) const SCTP_CANT_STR_ASSOC: u16 = 4;
pub(crate) const SCTP_ADDR_POTENTIALLY_FAILED: i32 = 6;
pub(crate) const SCTP_PARTIAL_DELIVERY_ABORTED: u32 = 0;

pub(crate) const CMSG_SNDINFO: i32 = 2;
pub(crate) const CMSG_RCVINFO: i32 = 3;
pub(crate) const CMSG_PRINFO: i32 = 5;
pub(crate) const CMSG_DSTADDRV4: i32 = 7;
pub(crate) const CMSG_DSTADDRV6: i32 = 8;

pub(crate) const SCTP_UNORDERED: u16 = 1 << 0;
pub(crate) const SCTP_ADDR_OVER: u16 = 1 << 1;
pub(crate) const SCTP_ABORT: u16 = 1 << 2;
/// Linux `MSG_FIN`. `SCTP_EOF` in `linux/sctp.h`.
pub(crate) const SCTP_EOF_FLAG: u16 = 0x200;

const SCTP_FUTURE_ASSOC: i32 = 0;
const SCTP_PR_SCTP_NONE: u16 = 0x0000;
const SCTP_PR_SCTP_TTL: u16 = 0x0010;
const SCTP_PR_SCTP_RTX: u16 = 0x0020;
const SCTP_PR_SCTP_PRIO: u16 = 0x0030;
const SCTP_PR_SCTP_MASK: u16 = 0x0030;
const SCTP_PR_TTL_FLOOR_MS: u32 = 1;
const SCTP_PR_RTX_FLOOR: u32 = 0;
const AUTH_KEY_ID: u16 = 1;

const SCTP_SS_FCFS: u32 = 0;
const SCTP_SS_PRIO: u32 = 1;
const SCTP_SS_RR: u32 = 2;
const SCTP_SS_FC: u32 = 3;
const SCTP_SS_WFQ: u32 = 4;

const ASCONF_CHUNK: u8 = 0xC1;
const ASCONF_ACK_CHUNK: u8 = 0x80;

#[repr(C)]
struct InitMsg {
    num_ostreams: u16,
    max_instreams: u16,
    max_attempts: u16,
    max_init_timeo: u16,
}

#[repr(C)]
struct AssocValue {
    assoc_id: i32,
    assoc_value: u32,
}

#[repr(C)]
struct DefaultPrinfo {
    pr_assoc_id: i32,
    pr_value: u32,
    pr_policy: u16,
}

#[repr(C)]
struct GetaddrsOld {
    assoc_id: i32,
    addr_num: i32,
    addrs: *mut libc::sockaddr,
}

/// RFC 6458 §8.1.28 on the listening socket. Non-zero enables the option.
///
/// The name is the FreeBSD libc constant. A rejected call leaves `MSG_EOR`
/// on `send` as it stands.
#[cfg(target_os = "freebsd")]
pub(crate) fn enable_explicit_eor(fd: i32) {
    let _ = set_int(fd, libc::SCTP_EXPLICIT_EOR, 1);
}

/// This libc pin has no name for the option. `send` still passes `MSG_EOR`.
#[cfg(all(unix, not(target_os = "freebsd")))]
pub(crate) fn enable_explicit_eor(_fd: i32) {}

#[cfg(unix)]
fn set_int(fd: i32, option: i32, value: i32) -> io::Result<()> {
    set_ref(fd, option, &value)
}

#[cfg(unix)]
fn get_int(fd: i32, option: i32) -> io::Result<i32> {
    let mut value = 0_i32;
    get_ref(fd, option, &mut value)?;
    Ok(value)
}

#[cfg(unix)]
fn set_assoc(fd: i32, option: i32, value: u32) -> io::Result<()> {
    let assoc = AssocValue {
        assoc_id: SCTP_FUTURE_ASSOC,
        assoc_value: value,
    };
    let _ = (assoc.assoc_id, assoc.assoc_value);
    set_ref(fd, option, &assoc)
}

#[cfg(unix)]
fn get_assoc(fd: i32, option: i32) -> io::Result<u32> {
    let mut assoc = AssocValue {
        assoc_id: SCTP_FUTURE_ASSOC,
        assoc_value: 0,
    };
    get_ref(fd, option, &mut assoc)?;
    Ok(assoc.assoc_value)
}

#[cfg(unix)]
fn set_ref<T>(fd: i32, option: i32, value: &T) -> io::Result<()> {
    let len = socklen(std::mem::size_of::<T>())?;
    loop {
        // SAFETY: `value` is a `repr(C)` option blob for this `setsockopt`.
        // `fd` stays open in the caller. The kernel copies `len` bytes.
        let rc = unsafe {
            libc::setsockopt(
                fd,
                libc::IPPROTO_SCTP,
                option,
                (value as *const T).cast(),
                len,
            )
        };
        if rc == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(error);
    }
}

#[cfg(unix)]
fn get_ref<T>(fd: i32, option: i32, value: &mut T) -> io::Result<()> {
    let mut len = socklen(std::mem::size_of::<T>())?;
    loop {
        // SAFETY: `value` is writable for this `getsockopt` and is large enough
        // for the option. `fd` stays open in the caller.
        let rc = unsafe {
            libc::getsockopt(
                fd,
                libc::IPPROTO_SCTP,
                option,
                (value as *mut T).cast(),
                &mut len,
            )
        };
        if rc == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(error);
    }
}

#[cfg(unix)]
fn socklen(len: usize) -> io::Result<libc::socklen_t> {
    libc::socklen_t::try_from(len)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "SCTP option is too large"))
}

#[cfg(unix)]
fn set_auth_chunk(fd: i32, chunk: u8) -> io::Result<()> {
    #[repr(C)]
    struct AuthChunk {
        sauth_chunk: u8,
    }
    let value = AuthChunk { sauth_chunk: chunk };
    let _ = value.sauth_chunk;
    set_ref(fd, SCTP_AUTH_CHUNK, &value)
}

#[cfg(unix)]
fn set_active_auth_key(fd: i32) -> io::Result<()> {
    let value = AuthKeyId {
        assoc_id: SCTP_FUTURE_ASSOC,
        keynumber: AUTH_KEY_ID,
        pad: 0,
    };
    let _ = (value.assoc_id, value.keynumber, value.pad);
    set_ref(fd, SCTP_AUTH_ACTIVE_KEY, &value)
}

#[repr(C)]
struct AuthKeyId {
    assoc_id: i32,
    keynumber: u16,
    pad: u16,
}

#[repr(C)]
pub(crate) struct SndInfo {
    pub(crate) sid: u16,
    pub(crate) flags: u16,
    pub(crate) ppid: u32,
    pub(crate) context: u32,
    pub(crate) assoc_id: i32,
}

#[repr(C)]
pub(crate) struct PrInfo {
    pub(crate) policy: u16,
    pub(crate) pad: u16,
    pub(crate) value: u32,
}

#[repr(C)]
struct StreamValue {
    assoc_id: i32,
    stream_id: u16,
    stream_value: u16,
}

#[repr(C)]
struct SctpEvent {
    assoc_id: i32,
    se_type: u16,
    se_on: u8,
    pad: u8,
}

#[repr(C)]
struct PeeloffArg {
    assoc_id: i32,
    sd: i32,
}

#[repr(C)]
struct AddStreams {
    assoc_id: i32,
    instrms: u16,
    outstrms: u16,
}

/// Read-only association status. The kernel fills this.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SctpAssocStatus {
    /// Association id. Zero on a one-to-one socket before the kernel assigns one.
    pub assoc_id: i32,
    /// `sstat_state`.
    pub state: i32,
    /// Peer receive window.
    pub receive_window: u32,
    /// Unacknowledged data chunks.
    pub unacked: u16,
    /// Pending data chunks.
    pub pending: u16,
    /// Inbound streams.
    pub inbound_streams: u16,
    /// Outbound streams.
    pub outbound_streams: u16,
    /// Fragmentation point.
    pub fragmentation_point: u32,
}

/// Read-only path info for one peer address.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SctpPeerPath {
    /// `spinfo_state`.
    pub state: i32,
    /// Congestion window.
    pub cwnd: u32,
    /// Smoothed RTT.
    pub srtt: u32,
    /// Retransmission timeout.
    pub rto: u32,
    /// Path MTU.
    pub mtu: u32,
}

#[cfg(unix)]
fn set_auth_key(fd: i32, key: &SctpAuthKey) -> io::Result<()> {
    let bytes = key.as_bytes();
    let key_len = u16::try_from(bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "SCTP AUTH key is too long"))?;
    let mut buffer = Vec::with_capacity(8 + bytes.len());
    buffer.extend_from_slice(&SCTP_FUTURE_ASSOC.to_ne_bytes());
    buffer.extend_from_slice(&AUTH_KEY_ID.to_ne_bytes());
    buffer.extend_from_slice(&key_len.to_ne_bytes());
    buffer.extend_from_slice(bytes);
    let result = set_bytes(fd, SCTP_AUTH_KEY, &buffer);
    buffer.fill(0);
    result
}

#[cfg(unix)]
fn set_udp_port(fd: i32, port: u16) -> io::Result<()> {
    let mut buffer = vec![0_u8; udp_encaps_len()];
    write_family(&mut buffer)?;
    let port_at = storage_offset() + 128;
    buffer[port_at..port_at + 2].copy_from_slice(&port.to_be_bytes());
    set_bytes(fd, SCTP_REMOTE_UDP_ENCAPS_PORT, &buffer).map_err(|error| {
        io::Error::new(
            io::ErrorKind::Unsupported,
            format!("SCTP UDP encapsulation was rejected: {error}"),
        )
    })
}

#[cfg(unix)]
fn get_probe_interval(fd: i32) -> io::Result<()> {
    let mut buffer = vec![0_u8; probe_interval_len()];
    write_family(&mut buffer)?;
    get_bytes(fd, SCTP_PLPMTUD_PROBE_INTERVAL, &mut buffer)
}

#[cfg(unix)]
fn apply_potentially_failed(fd: i32, profile: &SctpProfile, report: &mut SctpSocketReport) {
    // RFC 7829. SCTP_EXPOSE_POTENTIALLY_FAILED_STATE stays off, so recvmsg
    // still returns user records.
    let Ok((maxrxt, mut threshold)) = read_path_thresholds(fd) else {
        report.potentially_failed = false;
        report.push(SctpExtension::PotentiallyFailed);
        return;
    };
    if profile.potentially_failed && threshold == 0 {
        threshold = 1;
    } else if !profile.potentially_failed {
        threshold = 0;
    }
    if write_path_thresholds(fd, maxrxt, threshold).is_err() {
        report.potentially_failed = false;
        report.push(SctpExtension::PotentiallyFailed);
        return;
    }
    report.potentially_failed = threshold != 0;
}

#[cfg(unix)]
fn apply_ecn(fd: i32, report: &mut SctpSocketReport) {
    match get_assoc(fd, SCTP_ECN_SUPPORTED) {
        Ok(value) => report.ecn = value != 0,
        Err(_) => {
            report.ecn = false;
            report.push(SctpExtension::ExplicitCongestionNotification);
        }
    }
}

#[cfg(unix)]
fn read_path_thresholds(fd: i32) -> io::Result<(u16, u16)> {
    let mut buffer = vec![0_u8; paddrthlds_len()];
    write_family(&mut buffer)?;
    get_bytes(fd, SCTP_PEER_ADDR_THLDS, &mut buffer)?;
    let (max_at, pf_at) = threshold_offsets();
    Ok((u16_at(&buffer, max_at)?, u16_at(&buffer, pf_at)?))
}

#[cfg(unix)]
fn write_path_thresholds(fd: i32, maxrxt: u16, threshold: u16) -> io::Result<()> {
    let mut buffer = vec![0_u8; paddrthlds_len()];
    write_family(&mut buffer)?;
    let (max_at, pf_at) = threshold_offsets();
    put_u16(&mut buffer, max_at, maxrxt)?;
    put_u16(&mut buffer, pf_at, threshold)?;
    set_bytes(fd, SCTP_PEER_ADDR_THLDS, &buffer)
}

#[cfg(unix)]
fn threshold_offsets() -> (usize, usize) {
    let base = storage_offset() + 128;
    (base, base + 2)
}

fn paddrthlds_len() -> usize {
    align_len(storage_offset() + 128 + 4)
}

#[cfg(unix)]
fn u16_at(bytes: &[u8], at: usize) -> io::Result<u16> {
    let slice = bytes.get(at..at + 2).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "SCTP threshold is out of range",
        )
    })?;
    let mut raw = [0_u8; 2];
    raw.copy_from_slice(slice);
    Ok(u16::from_ne_bytes(raw))
}

#[cfg(unix)]
fn put_u16(bytes: &mut [u8], at: usize, value: u16) -> io::Result<()> {
    let slice = bytes.get_mut(at..at + 2).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "SCTP threshold is out of range",
        )
    })?;
    slice.copy_from_slice(&value.to_ne_bytes());
    Ok(())
}

#[cfg(unix)]
fn write_family(buffer: &mut [u8]) -> io::Result<()> {
    let family = u16::try_from(libc::AF_INET).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "SCTP address family is too wide",
        )
    })?;
    let family_at = storage_offset();
    buffer[family_at..family_at + 2].copy_from_slice(&family.to_ne_bytes());
    Ok(())
}

fn storage_offset() -> usize {
    if cfg!(target_pointer_width = "64") {
        8
    } else {
        4
    }
}

fn align_len(raw: usize) -> usize {
    let align = storage_offset();
    raw.div_ceil(align) * align
}

fn udp_encaps_len() -> usize {
    align_len(storage_offset() + 128 + 2)
}

fn probe_interval_len() -> usize {
    align_len(storage_offset() + 128 + 4)
}

#[cfg(unix)]
fn pack_addresses(addresses: &[SocketAddr]) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    for address in addresses {
        match address {
            SocketAddr::V4(v4) => {
                let family = u16::try_from(libc::AF_INET).map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "SCTP address family is too wide",
                    )
                })?;
                bytes.extend_from_slice(&family.to_ne_bytes());
                bytes.extend_from_slice(&v4.port().to_be_bytes());
                bytes.extend_from_slice(&v4.ip().octets());
                bytes.extend_from_slice(&[0_u8; 8]);
            }
            SocketAddr::V6(v6) => {
                let family = u16::try_from(libc::AF_INET6).map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "SCTP address family is too wide",
                    )
                })?;
                bytes.extend_from_slice(&family.to_ne_bytes());
                bytes.extend_from_slice(&v6.port().to_be_bytes());
                bytes.extend_from_slice(&0_u32.to_ne_bytes());
                bytes.extend_from_slice(&v6.ip().octets());
                bytes.extend_from_slice(&v6.scope_id().to_ne_bytes());
            }
        }
    }
    Ok(bytes)
}

#[cfg(unix)]
fn bindx_add(fd: i32, addresses: &[SocketAddr]) -> io::Result<()> {
    let packed = pack_addresses(addresses)?;
    set_bytes(fd, SCTP_SOCKOPT_BINDX_ADD, &packed)
}

#[cfg(unix)]
fn set_bytes(fd: i32, option: i32, bytes: &[u8]) -> io::Result<()> {
    let len = socklen(bytes.len())?;
    loop {
        // SAFETY: `bytes` is the option value for this `setsockopt`. `fd` stays
        // open in the caller. The kernel copies `len` bytes.
        let rc =
            unsafe { libc::setsockopt(fd, libc::IPPROTO_SCTP, option, bytes.as_ptr().cast(), len) };
        if rc == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(error);
    }
}

#[cfg(unix)]
fn get_bytes(fd: i32, option: i32, bytes: &mut [u8]) -> io::Result<()> {
    let mut len = socklen(bytes.len())?;
    loop {
        // SAFETY: `bytes` is writable for this `getsockopt`. `fd` stays open
        // in the caller.
        let rc = unsafe {
            libc::getsockopt(
                fd,
                libc::IPPROTO_SCTP,
                option,
                bytes.as_mut_ptr().cast(),
                &mut len,
            )
        };
        if rc == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(error);
    }
}

#[cfg(unix)]
fn connectx(fd: i32, addresses: &[SocketAddr]) -> io::Result<()> {
    let mut packed = pack_addresses(addresses)?;
    let addr_num = i32::try_from(packed.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "SCTP address list is too large",
        )
    })?;
    let mut param = GetaddrsOld {
        assoc_id: 0,
        addr_num,
        addrs: packed.as_mut_ptr().cast(),
    };
    let _ = (param.assoc_id, param.addr_num, param.addrs);
    let mut len = socklen(std::mem::size_of::<GetaddrsOld>())?;
    loop {
        // SAFETY: option 111 is Linux `sctp_getsockopt_connectx3`. The kernel
        // reads `sctp_getaddrs_old` (`addr_num` is the byte length) and starts
        // the association. `packed` stays alive for this call. `EINPROGRESS`
        // on a non-blocking socket means the handshake has started.
        let rc = unsafe {
            libc::getsockopt(
                fd,
                libc::IPPROTO_SCTP,
                SCTP_SOCKOPT_CONNECTX3,
                (&mut param as *mut GetaddrsOld).cast(),
                &mut len,
            )
        };
        if rc == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        if error.raw_os_error() == Some(libc::EINPROGRESS) {
            return Ok(());
        }
        return Err(error);
    }
}

#[cfg(unix)]
pub(crate) fn peel_off_fd(fd: i32, assoc_id: i32) -> io::Result<i32> {
    let mut arg = PeeloffArg { assoc_id, sd: -1 };
    let _ = (arg.assoc_id, arg.sd);
    let mut len = socklen(std::mem::size_of::<PeeloffArg>())?;
    loop {
        // SAFETY: option 102 is Linux `sctp_getsockopt_peeloff`. The kernel
        // writes a new descriptor into `sd` and installs it. This process
        // becomes the only owner. `rc > 0` is that descriptor, not a failure.
        let rc = unsafe {
            libc::getsockopt(
                fd,
                libc::IPPROTO_SCTP,
                SCTP_SOCKOPT_PEELOFF,
                (&mut arg as *mut PeeloffArg).cast(),
                &mut len,
            )
        };
        if rc >= 0 {
            if arg.sd < 0 {
                return Err(io::Error::other("SCTP peel-off returned no descriptor"));
            }
            return Ok(arg.sd);
        }
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(error);
    }
}

#[cfg(unix)]
pub(crate) fn reset_streams(
    fd: i32,
    assoc_id: i32,
    incoming: bool,
    outgoing: bool,
    streams: &[u16],
) -> io::Result<()> {
    let mut flags = 0_u16;
    if incoming {
        flags |= SCTP_STREAM_RESET_INCOMING;
    }
    if outgoing {
        flags |= SCTP_STREAM_RESET_OUTGOING;
    }
    let count = u16::try_from(streams.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "SCTP stream list is too long"))?;
    let mut bytes = Vec::with_capacity(8 + streams.len() * 2);
    bytes.extend_from_slice(&assoc_id.to_ne_bytes());
    bytes.extend_from_slice(&flags.to_ne_bytes());
    bytes.extend_from_slice(&count.to_ne_bytes());
    for stream in streams {
        bytes.extend_from_slice(&stream.to_ne_bytes());
    }
    set_bytes(fd, SCTP_RESET_STREAMS, &bytes)
}

#[cfg(unix)]
pub(crate) fn reset_association(fd: i32, assoc_id: i32) -> io::Result<()> {
    set_ref(fd, SCTP_RESET_ASSOC, &assoc_id)
}

#[cfg(unix)]
pub(crate) fn add_streams(fd: i32, assoc_id: i32, inbound: u16, outbound: u16) -> io::Result<()> {
    let value = AddStreams {
        assoc_id,
        instrms: inbound,
        outstrms: outbound,
    };
    let _ = (value.assoc_id, value.instrms, value.outstrms);
    set_ref(fd, SCTP_ADD_STREAMS, &value)
}

#[cfg(unix)]
pub(crate) fn bindx_remove(fd: i32, addresses: &[SocketAddr]) -> io::Result<()> {
    let packed = pack_addresses(addresses)?;
    set_bytes(fd, SCTP_SOCKOPT_BINDX_REM, &packed)
}

#[cfg(unix)]
pub(crate) fn set_primary(fd: i32, assoc_id: i32, address: SocketAddr) -> io::Result<()> {
    let bytes = pack_primary(assoc_id, address)?;
    set_bytes(fd, SCTP_PRIMARY_ADDR, &bytes)
}

#[cfg(unix)]
pub(crate) fn set_peer_primary(fd: i32, assoc_id: i32, address: SocketAddr) -> io::Result<()> {
    let bytes = pack_primary(assoc_id, address)?;
    set_bytes(fd, SCTP_SET_PEER_PRIMARY_ADDR, &bytes)
}

#[cfg(unix)]
fn pack_primary(assoc_id: i32, address: SocketAddr) -> io::Result<Vec<u8>> {
    let mut bytes = vec![0_u8; 4 + 128];
    bytes[..4].copy_from_slice(&assoc_id.to_ne_bytes());
    write_storage(&mut bytes[4..], address)?;
    Ok(bytes)
}

#[cfg(unix)]
fn write_storage(bytes: &mut [u8], address: SocketAddr) -> io::Result<()> {
    if bytes.len() < 128 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "SCTP address storage is short",
        ));
    }
    match address {
        SocketAddr::V4(v4) => {
            let family = u16::try_from(libc::AF_INET).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "SCTP address family is too wide",
                )
            })?;
            bytes[..2].copy_from_slice(&family.to_ne_bytes());
            bytes[2..4].copy_from_slice(&v4.port().to_be_bytes());
            bytes[4..8].copy_from_slice(&v4.ip().octets());
        }
        SocketAddr::V6(v6) => {
            let family = u16::try_from(libc::AF_INET6).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "SCTP address family is too wide",
                )
            })?;
            bytes[..2].copy_from_slice(&family.to_ne_bytes());
            bytes[2..4].copy_from_slice(&v6.port().to_be_bytes());
            bytes[8..24].copy_from_slice(&v6.ip().octets());
            bytes[24..28].copy_from_slice(&v6.scope_id().to_ne_bytes());
        }
    }
    Ok(())
}

#[cfg(unix)]
pub(crate) fn read_status(fd: i32, assoc_id: i32) -> io::Result<SctpAssocStatus> {
    let mut bytes = vec![0_u8; 512];
    bytes[..4].copy_from_slice(&assoc_id.to_ne_bytes());
    get_bytes(fd, SCTP_STATUS, &mut bytes)?;
    Ok(SctpAssocStatus {
        assoc_id: i32_at(&bytes, 0)?,
        state: i32_at(&bytes, 4)?,
        receive_window: u32_at(&bytes, 8)?,
        unacked: u16_at(&bytes, 12)?,
        pending: u16_at(&bytes, 14)?,
        inbound_streams: u16_at(&bytes, 16)?,
        outbound_streams: u16_at(&bytes, 18)?,
        fragmentation_point: u32_at(&bytes, 20)?,
    })
}

#[cfg(unix)]
pub(crate) fn read_peer_addr_info(
    fd: i32,
    assoc_id: i32,
    address: SocketAddr,
) -> io::Result<SctpPeerPath> {
    let mut bytes = vec![0_u8; 152];
    bytes[..4].copy_from_slice(&assoc_id.to_ne_bytes());
    write_storage(&mut bytes[4..132], address)?;
    get_bytes(fd, SCTP_GET_PEER_ADDR_INFO, &mut bytes)?;
    Ok(SctpPeerPath {
        state: i32_at(&bytes, 132)?,
        cwnd: u32_at(&bytes, 136)?,
        srtt: u32_at(&bytes, 140)?,
        rto: u32_at(&bytes, 144)?,
        mtu: u32_at(&bytes, 148)?,
    })
}

#[cfg(unix)]
pub(crate) fn read_peer_addrs(fd: i32, assoc_id: i32) -> io::Result<Vec<SocketAddr>> {
    read_addr_list(fd, SCTP_GET_PEER_ADDRS, assoc_id)
}

#[cfg(unix)]
pub(crate) fn read_local_addrs(fd: i32, assoc_id: i32) -> io::Result<Vec<SocketAddr>> {
    read_addr_list(fd, SCTP_GET_LOCAL_ADDRS, assoc_id)
}

#[cfg(unix)]
fn read_addr_list(fd: i32, option: i32, assoc_id: i32) -> io::Result<Vec<SocketAddr>> {
    let mut bytes = vec![0_u8; 8 + 128 * 8];
    bytes[..4].copy_from_slice(&assoc_id.to_ne_bytes());
    get_bytes(fd, option, &mut bytes)?;
    let count = usize::try_from(u32_at(&bytes, 4)?)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "SCTP address count is invalid"))?;
    parse_sockaddrs(&bytes[8..], count)
}

#[cfg(unix)]
fn parse_sockaddrs(bytes: &[u8], count: usize) -> io::Result<Vec<SocketAddr>> {
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};
    let mut out = Vec::with_capacity(count);
    let mut offset = 0;
    for _ in 0..count {
        let family = u16_at(bytes, offset)?;
        if family == u16::try_from(libc::AF_INET).unwrap_or(0) {
            let port = u16::from_be_bytes(
                bytes
                    .get(offset + 2..offset + 4)
                    .ok_or_else(short_address)?
                    .try_into()
                    .unwrap_or([0, 0]),
            );
            let octets = bytes
                .get(offset + 4..offset + 8)
                .ok_or_else(short_address)?;
            let ip = Ipv4Addr::new(octets[0], octets[1], octets[2], octets[3]);
            out.push(SocketAddr::V4(SocketAddrV4::new(ip, port)));
            offset += 16;
        } else if family == u16::try_from(libc::AF_INET6).unwrap_or(0) {
            let port = u16::from_be_bytes(
                bytes
                    .get(offset + 2..offset + 4)
                    .ok_or_else(short_address)?
                    .try_into()
                    .unwrap_or([0, 0]),
            );
            let octets = bytes
                .get(offset + 8..offset + 24)
                .ok_or_else(short_address)?;
            let mut raw = [0_u8; 16];
            raw.copy_from_slice(octets);
            let scope = u32_at(bytes, offset + 24)?;
            out.push(SocketAddr::V6(SocketAddrV6::new(
                Ipv6Addr::from(raw),
                port,
                0,
                scope,
            )));
            offset += 28;
        } else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "SCTP address family is unknown",
            ));
        }
    }
    Ok(out)
}

fn short_address() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "SCTP address list is short")
}

#[cfg(unix)]
pub(crate) fn read_assoc_ids(fd: i32) -> io::Result<Vec<i32>> {
    let mut bytes = vec![0_u8; 4 + 128 * 4];
    get_bytes(fd, SCTP_GET_ASSOC_ID_LIST, &mut bytes)?;
    let count = usize::try_from(u32_at(&bytes, 0)?).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "SCTP association list is invalid",
        )
    })?;
    let mut ids = Vec::with_capacity(count);
    for index in 0..count {
        ids.push(i32_at(&bytes, 4 + index * 4)?);
    }
    Ok(ids)
}

#[cfg(unix)]
pub(crate) fn read_max_burst(fd: i32, assoc_id: i32) -> io::Result<u32> {
    let mut assoc = AssocValue {
        assoc_id,
        assoc_value: 0,
    };
    get_ref(fd, SCTP_MAX_BURST, &mut assoc)?;
    Ok(assoc.assoc_value)
}

#[cfg(unix)]
fn i32_at(bytes: &[u8], at: usize) -> io::Result<i32> {
    let slice = bytes.get(at..at + 4).ok_or_else(short_address)?;
    let mut raw = [0_u8; 4];
    raw.copy_from_slice(slice);
    Ok(i32::from_ne_bytes(raw))
}

#[cfg(unix)]
fn u32_at(bytes: &[u8], at: usize) -> io::Result<u32> {
    let slice = bytes.get(at..at + 4).ok_or_else(short_address)?;
    let mut raw = [0_u8; 4];
    raw.copy_from_slice(slice);
    Ok(u32::from_ne_bytes(raw))
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use super::{
        FIXED_UNSUPPORTED, SctpAddressMode, SctpAuthKey, SctpExtension, SctpProfile,
        SctpReliability, SctpScheduler, SctpSocketReport, gate_sctp_profile, paddrthlds_len,
        probe_interval_len, udp_encaps_len,
    };

    fn one() -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], 9))
    }

    fn two() -> [SocketAddr; 2] {
        [
            SocketAddr::from(([127, 0, 0, 1], 9)),
            SocketAddr::from(([127, 0, 0, 1], 10)),
        ]
    }

    #[test]
    fn default_profile_is_one_reliable_stream() {
        let profile = SctpProfile::default();
        assert!(profile.no_delay);
        assert_eq!(profile.outbound_streams, 1);
        assert_eq!(profile.inbound_streams, 1);
        assert_eq!(profile.reliability, SctpReliability::Full);
        assert_eq!(profile.addresses, SctpAddressMode::Off);
        assert_eq!(profile.scheduler, SctpScheduler::Fcfs);
        assert!(!profile.interleaving);
        assert!(profile.potentially_failed);
        assert!(!profile.zero_checksum);
        assert_eq!(profile.lower_layer, super::SctpLowerLayer::None);
        assert_eq!(profile.udp_encapsulation_port, None);
        assert_eq!(profile.style, super::SctpSocketStyle::OneToOne);
        assert_eq!(profile.delivery, super::SctpManyDelivery::PeelOff);
        assert_eq!(profile.autoclose, None);
        assert_eq!(profile.ttl_ms, None);
        assert_eq!(profile.retransmit_limit, None);
        assert_eq!(profile.priority_value, 0);
        assert_eq!(profile.scheduler_value, 0);
        let report = gate_sctp_profile(&profile, &[one()], None).expect("default");
        assert!(report.no_delay());
        assert_eq!(report.outbound_streams(), 1);
        assert_eq!(report.inbound_streams(), 1);
        assert_eq!(report.reliability(), SctpReliability::Full);
        assert_eq!(report.addresses(), SctpAddressMode::Off);
        assert_eq!(report.scheduler(), SctpScheduler::Fcfs);
        assert!(!report.interleaving());
        assert!(report.potentially_failed());
        assert!(!report.ecn());
        assert!(!report.udp_encapsulation());
        assert!(!report.authentication());
        assert_eq!(report.style(), super::SctpSocketStyle::OneToOne);
        assert_eq!(report.delivery(), super::SctpManyDelivery::PeelOff);
        assert_eq!(report.unsupported(), &FIXED_UNSUPPORTED);
        assert!(!report.unsupported().contains(&SctpExtension::PeelOff));
        assert!(!report.unsupported().contains(&SctpExtension::AncillaryData));
    }

    #[test]
    fn fixed_unsupported_names_the_foreign_protocols() {
        let report = gate_sctp_profile(&SctpProfile::default(), &[one()], None).expect("default");
        assert_eq!(report.unsupported().len(), 11);
        assert!(!report.unsupported().contains(&SctpExtension::PeelOff));
        assert!(!report.unsupported().contains(&SctpExtension::AncillaryData));
        assert_eq!(
            report.unsupported(),
            &[
                SctpExtension::TlsOverSctp,
                SctpExtension::DtlsForSctp,
                SctpExtension::DtlsEncapsulation,
                SctpExtension::SdpOfferAnswer,
                SctpExtension::ClueDataChannel,
                SctpExtension::Sigtran,
                SctpExtension::Gist,
                SctpExtension::Forces,
                SctpExtension::Sip,
                SctpExtension::DirectDataPlacement,
                SctpExtension::WebRtcDataChannel,
            ]
        );
    }

    #[test]
    fn zero_checksum_fails_before_a_socket() {
        let profile = SctpProfile {
            zero_checksum: true,
            ..SctpProfile::default()
        };
        let error = gate_sctp_profile(&profile, &[one()], None).expect_err("rejected");
        assert_eq!(error.to_string(), super::ZERO_CHECKSUM_NEEDS_LOWER_LAYER);
        assert_ne!(error.to_string(), "SCTP is not available");
        assert_ne!(error.to_string(), "SCTP one-to-many is not available");
    }

    #[test]
    fn zero_checksum_with_dtls_and_no_option_macro_fails_before_a_socket() {
        let profile = SctpProfile {
            zero_checksum: true,
            lower_layer: super::SctpLowerLayer::Dtls,
            ..SctpProfile::default()
        };
        if super::accept_zero_checksum_option().is_some() {
            let report =
                gate_sctp_profile(&profile, &[one()], None).expect("header has the option");
            assert_eq!(report.unsupported(), &FIXED_UNSUPPORTED);
            return;
        }
        let error = gate_sctp_profile(&profile, &[one()], None).expect_err("rejected");
        assert_eq!(error.to_string(), super::ZERO_CHECKSUM_OPTION_ABSENT);
        assert_ne!(error.to_string(), "SCTP is not available");
        assert_ne!(error.to_string(), "SCTP one-to-many is not available");
        assert_ne!(error.to_string(), super::ZERO_CHECKSUM_NEEDS_LOWER_LAYER);
    }

    #[test]
    fn dtls_without_zero_checksum_is_not_a_checksum_refusal() {
        let profile = SctpProfile {
            zero_checksum: false,
            lower_layer: super::SctpLowerLayer::Dtls,
            ..SctpProfile::default()
        };
        let report = gate_sctp_profile(&profile, &[one()], None).expect("dtls alone");
        assert_eq!(report.unsupported(), &FIXED_UNSUPPORTED);
        assert!(!report.unsupported().contains(&SctpExtension::PeelOff));
        assert!(!report.unsupported().contains(&SctpExtension::AncillaryData));
    }

    #[test]
    fn complete_dtls_removes_only_the_finished_name() {
        let mut report = SctpSocketReport::seeded();
        assert_eq!(report.unsupported().len(), 11);
        report.complete_dtls(SctpExtension::TlsOverSctp);
        assert_eq!(report.unsupported(), &FIXED_UNSUPPORTED);
        report.complete_dtls(SctpExtension::DtlsForSctp);
        assert_eq!(report.unsupported().len(), 10);
        assert!(!report.unsupported().contains(&SctpExtension::DtlsForSctp));
        assert!(
            report
                .unsupported()
                .contains(&SctpExtension::DtlsEncapsulation)
        );
        for name in FIXED_UNSUPPORTED {
            if name != SctpExtension::DtlsForSctp {
                assert!(report.unsupported().contains(&name));
            }
        }
    }

    #[test]
    fn zero_checksum_edmid_is_sctp_over_dtls() {
        assert_eq!(super::SCTP_OVER_DTLS_EDMID, 1);
        assert_ne!(super::SCTP_OVER_DTLS_EDMID, 0);
        let rejected = super::zero_checksum_rejected(std::io::Error::from_raw_os_error(95));
        assert_eq!(rejected.to_string(), super::ZERO_CHECKSUM_OPTION_REJECTED);
        assert_ne!(rejected.to_string(), "SCTP is not available");
    }

    #[test]
    fn require_rejects_one_address_or_a_missing_key() {
        let profile = SctpProfile {
            addresses: SctpAddressMode::Require,
            ..SctpProfile::default()
        };
        let key = SctpAuthKey::new(b"secret-key-bytes");
        assert!(gate_sctp_profile(&profile, &[one()], Some(&key)).is_err());
        assert!(gate_sctp_profile(&profile, &two(), None).is_err());
        assert!(
            gate_sctp_profile(&profile, &two(), Some(&SctpAuthKey::new(Vec::<u8>::new()))).is_err()
        );
    }

    #[test]
    fn key_with_off_fails_before_a_socket() {
        let key = SctpAuthKey::new(b"secret-key-bytes");
        let error =
            gate_sctp_profile(&SctpProfile::default(), &[one()], Some(&key)).expect_err("rejected");
        assert!(error.to_string().contains("AUTH"), "{error}");
    }

    #[test]
    fn prefer_with_one_address_records_reconfiguration() {
        let profile = SctpProfile {
            addresses: SctpAddressMode::Prefer,
            ..SctpProfile::default()
        };
        let report = gate_sctp_profile(&profile, &[one()], None).expect("fallback");
        assert_eq!(report.addresses(), SctpAddressMode::Off);
        assert!(
            report
                .unsupported()
                .contains(&SctpExtension::AddressReconfiguration)
        );
    }

    #[test]
    fn auth_key_debug_redacts_bytes() {
        let key = SctpAuthKey::new(b"secret-key-bytes");
        let text = format!("{key:?}");
        assert_eq!(text, "<redacted>");
        assert!(!text.contains("secret-key-bytes"));
    }

    #[test]
    fn partial_reliability_limits_are_reachable() {
        assert_eq!(
            super::pr_policy(SctpReliability::Ttl),
            (super::SCTP_PR_SCTP_TTL, super::SCTP_PR_TTL_FLOOR_MS)
        );
        assert_eq!(
            super::pr_policy(SctpReliability::Retransmits),
            (super::SCTP_PR_SCTP_RTX, super::SCTP_PR_RTX_FLOOR)
        );
        assert_ne!(super::pr_policy(SctpReliability::Ttl).1, u32::MAX);
        assert_ne!(super::pr_policy(SctpReliability::Retransmits).1, u32::MAX);
    }

    #[test]
    fn user_message_interleaving_uses_level_two() {
        assert_eq!(super::fragment_interleave_level(false), 0);
        assert_eq!(super::fragment_interleave_level(true), 2);
        assert_eq!(
            super::fragment_interleave_for(super::SctpSocketStyle::OneToOne, false),
            0
        );
        assert_eq!(
            super::fragment_interleave_for(super::SctpSocketStyle::OneToOne, true),
            2
        );
        assert_eq!(
            super::fragment_interleave_for(super::SctpSocketStyle::OneToMany, false),
            1
        );
        assert_eq!(
            super::fragment_interleave_for(super::SctpSocketStyle::OneToMany, true),
            2
        );
        assert_eq!(
            super::fragment_interleave_fallback(super::SctpSocketStyle::OneToOne),
            0
        );
        assert_eq!(
            super::fragment_interleave_fallback(super::SctpSocketStyle::OneToMany),
            1
        );
    }

    #[test]
    fn sctp_profile_limits_follow_the_set_values() {
        let ttl = SctpProfile {
            reliability: SctpReliability::Ttl,
            ttl_ms: Some(40),
            ..SctpProfile::default()
        };
        assert_eq!(super::pr_policy_for(&ttl), (super::SCTP_PR_SCTP_TTL, 40));
        let retransmits = SctpProfile {
            reliability: SctpReliability::Retransmits,
            retransmit_limit: Some(3),
            ..SctpProfile::default()
        };
        assert_eq!(
            super::pr_policy_for(&retransmits),
            (super::SCTP_PR_SCTP_RTX, 3)
        );
        let priority = SctpProfile {
            reliability: SctpReliability::Priority,
            priority_value: 7,
            ..SctpProfile::default()
        };
        assert_eq!(
            super::pr_policy_for(&priority),
            (super::SCTP_PR_SCTP_PRIO, 7)
        );
    }

    #[test]
    fn sctp_peel_off_on_one_to_one_fails_before_a_second_session() {
        let error =
            super::ensure_many_peel_off(super::SctpSocketStyle::OneToOne).expect_err("one-to-one");
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        let text = error.to_string();
        assert!(text.contains("one-to-many"), "{text}");
        assert!(!text.contains("SCTP is not available"), "{text}");
        assert!(super::ensure_many_peel_off(super::SctpSocketStyle::OneToMany).is_ok());
    }

    #[test]
    fn sctp_many_subscribes_every_association_event() {
        assert_eq!(super::MANY_EVENTS.len(), 13);
        assert!(!super::MANY_EVENTS.contains(&super::SCTP_SN_TYPE_BASE));
    }

    #[test]
    fn linux_option_blobs_match_the_64_bit_header() {
        assert_eq!(std::mem::size_of::<super::AuthKeyId>(), 8);
        if cfg!(target_pointer_width = "64") {
            assert_eq!(udp_encaps_len(), 144);
            assert_eq!(probe_interval_len(), 144);
            assert_eq!(paddrthlds_len(), 144);
            assert_eq!(std::mem::size_of::<super::DefaultPrinfo>(), 12);
            assert_eq!(std::mem::size_of::<super::AssocValue>(), 8);
            assert_eq!(std::mem::size_of::<super::InitMsg>(), 8);
            assert_eq!(std::mem::size_of::<super::GetaddrsOld>(), 16);
            assert_eq!(std::mem::size_of::<super::SndInfo>(), 16);
            assert_eq!(std::mem::size_of::<super::PrInfo>(), 8);
            assert_eq!(std::mem::size_of::<super::StreamValue>(), 8);
            assert_eq!(std::mem::size_of::<super::SctpEvent>(), 8);
            assert_eq!(std::mem::size_of::<super::PeeloffArg>(), 8);
            assert_eq!(std::mem::size_of::<super::AddStreams>(), 8);
        }
    }
}
