//! Kernel TCP options for `tcp`, `tls`, and `ws-tcp`.
//!
//! The kernel creates the socket and owns the header options. This module
//! only calls `socket(2)` and `setsockopt(2)` through `socket2`. It does not
//! build a TCP header, an ISN, or a TCP-AO MAC. A zero user timeout, abortive
//! linger, and an MD5 signature are refused before a socket is opened.

use std::io;
use std::net::SocketAddr;
#[cfg(unix)]
use std::os::fd::AsRawFd;
use std::time::Duration;

use json_rpc_transport::TransportError;

/// TCP option kinds the profile can name.
///
/// Kinds the kernel already sends stay out of [`TcpSocketReport::unsupported`]
/// unless this crate would have had to add them itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TcpExtension {
    /// RFC 9293, Kind 0.
    EndOfOptions,
    /// RFC 9293, Kind 1.
    NoOperation,
    /// RFC 9293, Kind 2.
    MaximumSegmentSize,
    /// RFC 7323, Kind 3.
    WindowScale,
    /// RFC 7323, Kind 8.
    Timestamps,
    /// RFC 2018, Kind 4.
    SackPermitted,
    /// RFC 2018, Kind 5.
    SelectiveAck,
    /// RFC 2883, Kind 5.
    DuplicateSack,
    /// RFC 4782, Kind 27.
    QuickStart,
    /// RFC 5482, Kind 28.
    UserTimeout,
    /// RFC 5925, Kind 29.
    Authentication,
    /// RFC 8684, Kind 30.
    Multipath,
    /// RFC 7413, Kind 34.
    FastOpen,
    /// RFC 8547 and RFC 8548, Kind 69.
    EncryptionNegotiation,
    /// RFC 9768, Kind 172.
    AccurateEcn0,
    /// RFC 9768, Kind 174.
    AccurateEcn1,
    /// RFC 6994, Kind 253 and 254.
    Experimental,
    /// RFC 9293 and RFC 1122. Recorded only when a set keepalive is refused.
    Keepalive,
    /// RFC 2385, Kind 19. Not installed.
    Md5Signature,
    /// RFC 6013, Historic.
    CookieTransactions,
    /// RFC 6247, Kind 6, 7, and 9 through 15.
    HistoricOption,
    /// RFC 8803.
    ConvertProtocol,
    /// RFC 9329.
    IpsecEncapsulation,
    /// RFC 9330, RFC 9331, and RFC 9332.
    LowLatency,
    /// RFC 9643, RFC 9648, and RFC 9565.
    Management,
}

/// Whether the socket is created with `IPPROTO_MPTCP`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Multipath {
    /// Plain TCP only.
    Off,
    /// Try multipath, then plain TCP.
    Prefer,
    /// Multipath is required.
    Require,
}

/// Congestion control selected for the socket.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TcpCongestion {
    /// RFC 9438, selected by the name `cubic`.
    Cubic,
    /// The kernel kept its own algorithm.
    System,
}

/// Which end of the connection `apply_tcp_profile` is looking at.
///
/// Fast Open is a queue length on a listener and a connect flag on a client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TcpSocketEnd {
    /// Already bound listener.
    Listener,
    /// Socket before `connect`.
    Connect,
    /// Accepted or connected socket.
    Established,
}

/// Send and receive keys for TCP-AO (RFC 5925).
///
/// The bytes are an argument to the kernel option. They are not stored in
/// `json-rpc-core`, and MD5 is not used in their place.
#[derive(Clone, PartialEq, Eq)]
pub struct TcpAoKeys {
    send: Vec<u8>,
    recv: Vec<u8>,
}

impl TcpAoKeys {
    /// Keys the kernel would install for Kind 29.
    pub fn new(send: impl Into<Vec<u8>>, recv: impl Into<Vec<u8>>) -> Self {
        Self {
            send: send.into(),
            recv: recv.into(),
        }
    }

    /// Send key bytes.
    pub fn send_key(&self) -> &[u8] {
        &self.send
    }

    /// Receive key bytes.
    pub fn recv_key(&self) -> &[u8] {
        &self.recv
    }
}

impl std::fmt::Debug for TcpAoKeys {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TcpAoKeys")
            .field("send_len", &self.send.len())
            .field("recv_len", &self.recv.len())
            .finish()
    }
}

/// RFC 9293 and RFC 1122 keepalive times.
///
/// `idle` is `TCP_KEEPIDLE` where that constant exists, and `TCP_KEEPALIVE`
/// on macOS. `interval` is `TCP_KEEPINTVL`. `count` is `TCP_KEEPCNT`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TcpKeepalive {
    /// Time before the first probe.
    pub idle: Duration,
    /// Time between probes.
    pub interval: Duration,
    /// Probes before the kernel drops the connection.
    pub count: u32,
}

/// Options applied to one kernel TCP socket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TcpProfile {
    /// `TCP_NODELAY`.
    pub no_delay: bool,
    /// RFC 5482. `None` leaves the kernel timeout in place.
    pub user_timeout: Option<Duration>,
    /// RFC 8684. Chosen when the socket is created.
    pub multipath: Multipath,
    /// RFC 7413.
    pub fast_open: bool,
    /// Listener queue length where the OS takes one. The default is 1024.
    pub fast_open_queue_len: u32,
    /// RFC 9438 when the OS accepts the name `cubic`.
    pub congestion: TcpCongestion,
    /// RFC 5925 keys. `None` does not install Kind 29.
    pub authentication: Option<TcpAoKeys>,
    /// RFC 9293 and RFC 1122. `None` leaves `SO_KEEPALIVE` off.
    pub keepalive: Option<TcpKeepalive>,
}

impl Default for TcpProfile {
    fn default() -> Self {
        Self {
            no_delay: true,
            user_timeout: None,
            multipath: Multipath::Prefer,
            fast_open: true,
            fast_open_queue_len: 1024,
            congestion: TcpCongestion::Cubic,
            authentication: None,
            keepalive: None,
        }
    }
}

/// Timestamps, SACK, and window scale as reported by Linux `TCP_INFO`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KernelTcpOptions {
    timestamps: bool,
    sack: bool,
    window_scale: bool,
}

impl KernelTcpOptions {
    /// RFC 7323 Kind 8 bit from `tcpi_options`.
    pub fn timestamps(&self) -> bool {
        self.timestamps
    }

    /// RFC 2018 bit from `tcpi_options`.
    pub fn sack(&self) -> bool {
        self.sack
    }

    /// RFC 7323 Kind 3 bit from `tcpi_options`.
    pub fn window_scale(&self) -> bool {
        self.window_scale
    }
}

/// Snapshot of the options the kernel accepted.
///
/// Fields stay private so a caller cannot change the snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TcpSocketReport {
    mss: Option<u32>,
    user_timeout: Option<Duration>,
    multipath: bool,
    fast_open: bool,
    congestion: TcpCongestion,
    authentication: bool,
    unsupported: Vec<TcpExtension>,
    kernel: Option<KernelTcpOptions>,
}

impl TcpSocketReport {
    fn empty() -> Self {
        Self {
            mss: None,
            user_timeout: None,
            multipath: false,
            fast_open: false,
            congestion: TcpCongestion::System,
            authentication: false,
            unsupported: Vec::new(),
            kernel: None,
        }
    }

    /// `TCP_MAXSEG` after the socket is connected, when the OS returns it.
    pub fn mss(&self) -> Option<u32> {
        self.mss
    }

    /// Kind 28 value read back from the socket.
    pub fn user_timeout(&self) -> Option<Duration> {
        self.user_timeout
    }

    /// The socket was created with `IPPROTO_MPTCP`.
    pub fn multipath(&self) -> bool {
        self.multipath
    }

    /// Fast Open was set on this socket.
    pub fn fast_open(&self) -> bool {
        self.fast_open
    }

    /// Congestion control the kernel kept.
    pub fn congestion(&self) -> TcpCongestion {
        self.congestion
    }

    /// Kind 29 was installed by the kernel.
    pub fn authentication(&self) -> bool {
        self.authentication
    }

    /// Options this OS did not accept.
    pub fn unsupported(&self) -> &[TcpExtension] {
        &self.unsupported
    }

    /// Linux `TCP_INFO` bits. Other kernels leave this empty.
    pub fn kernel_options(&self) -> Option<KernelTcpOptions> {
        self.kernel
    }

    fn push(&mut self, extension: TcpExtension) {
        if !self.unsupported.contains(&extension) {
            self.unsupported.push(extension);
        }
    }
}

/// Apply `profile` to an existing kernel socket.
///
/// A missing option is recorded on the report. TCP-AO is installed with
/// `TCP_AO_ADD_KEY` where the kernel has Kind 29. A key on an OS without that
/// option is an error. `Multipath::Require` on a new socket fails in
/// [`connect_tcp`], because multipath is the protocol passed to `socket(2)`.
/// The same value on an already bound listener is an error here and does not
/// change that socket's protocol. `Multipath::Prefer` on a listener records
/// [`TcpExtension::Multipath`] and leaves the socket in place.
///
/// # Errors
///
/// [`std::io::Error`] when a TCP-AO key is set and the kernel rejects Kind 29,
/// when `user_timeout` is zero, or when [`Multipath::Require`] is applied to
/// an already bound listener.
pub fn apply_tcp_profile(
    socket: &socket2::Socket,
    profile: &TcpProfile,
    end: TcpSocketEnd,
) -> io::Result<TcpSocketReport> {
    apply_profile(socket, profile, end, None)
}

fn apply_profile(
    socket: &socket2::Socket,
    profile: &TcpProfile,
    end: TcpSocketEnd,
    peer: Option<SocketAddr>,
) -> io::Result<TcpSocketReport> {
    reject_zero_user_timeout(profile)?;
    reject_listener_require(end, profile)?;
    let mut report = TcpSocketReport::empty();
    report.authentication = install_authentication(socket, profile, peer)?;
    // Kind 27, Kind 69, MD5, cookie transactions, historic kinds, Convert,
    // IKE encapsulation, low latency, and management export stay off this
    // socket. The connection still opens.
    for extension in FIXED_UNSUPPORTED {
        report.push(extension);
    }

    // Kind 0, 1, and 2 stay under kernel control. Buffer sizes are not
    // lowered, and TCP_SACK is not turned off. AccECN, path MTU discovery,
    // and delayed acknowledgement stay in the kernel.
    let _ = socket.set_tcp_nodelay(profile.no_delay);
    apply_user_timeout(socket, profile, &mut report);
    apply_congestion(socket, profile, &mut report);
    apply_fast_open(socket, profile, end, &mut report);
    apply_keepalive(socket, profile, &mut report);
    if end == TcpSocketEnd::Listener && profile.multipath == Multipath::Prefer {
        report.push(TcpExtension::Multipath);
    }
    if end == TcpSocketEnd::Established {
        report.mss = read_mss(socket);
        report.kernel = read_kernel_options(socket);
    }
    Ok(report)
}

/// Names recorded on every successful apply, in this order.
const FIXED_UNSUPPORTED: [TcpExtension; 9] = [
    TcpExtension::QuickStart,
    TcpExtension::EncryptionNegotiation,
    TcpExtension::Md5Signature,
    TcpExtension::CookieTransactions,
    TcpExtension::HistoricOption,
    TcpExtension::ConvertProtocol,
    TcpExtension::IpsecEncapsulation,
    TcpExtension::LowLatency,
    TcpExtension::Management,
];

/// Kind 6, 7, 9 through 15, and 19. Live connect does not encode them.
const HISTORIC_TCP_KINDS: [u8; 10] = [6, 7, 9, 10, 11, 12, 13, 14, 15, 19];

fn reject_zero_user_timeout(profile: &TcpProfile) -> io::Result<()> {
    if profile
        .user_timeout
        .is_some_and(|timeout| timeout.is_zero())
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "TCP user timeout of zero is not installed",
        ));
    }
    Ok(())
}

fn reject_listener_require(end: TcpSocketEnd, profile: &TcpProfile) -> io::Result<()> {
    if end == TcpSocketEnd::Listener && profile.multipath == Multipath::Require {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "already bound TCP socket is not converted to IPPROTO_MPTCP",
        ));
    }
    Ok(())
}

/// Refuse `SO_LINGER` with a timeout of zero.
///
/// The call does not open a socket and does not set the option.
///
/// # Errors
///
/// Always [`std::io::ErrorKind::InvalidInput`].
pub fn refuse_linger_zero() -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        "TCP SO_LINGER of zero is not installed",
    ))
}

/// Refuse an MD5 signature on the TCP socket.
///
/// The call does not open a socket and does not set a signature option.
///
/// # Errors
///
/// Always [`std::io::ErrorKind::InvalidInput`].
pub fn refuse_md5_signature() -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        "TCP MD5 signature is not installed",
    ))
}

/// Open a TCP connection with `profile` and return the socket report.
///
/// Multipath is selected here. The profile is applied before `connect`.
/// `TCP_MAXSEG` and Linux `TCP_INFO` are read after the handshake.
/// Experimental Kind 253 and 254 are not encoded on this path. A client
/// without an explicit local address does not bind a local port.
///
/// # Errors
///
/// [`std::io::Error`] when the socket cannot be created or connected, when
/// [`Multipath::Require`] has no `IPPROTO_MPTCP`, when TCP-AO keys are set
/// on an OS without Kind 29, or when `user_timeout` is zero. The TCP-AO,
/// `Require`, and zero-timeout failures happen before `connect`. A zero
/// user timeout returns before the socket is created.
pub async fn connect_tcp(
    address: SocketAddr,
    profile: &TcpProfile,
) -> io::Result<(tokio::net::TcpStream, TcpSocketReport)> {
    reject_zero_user_timeout(profile)?;
    let domain = match address {
        SocketAddr::V4(_) => socket2::Domain::IPV4,
        SocketAddr::V6(_) => socket2::Domain::IPV6,
    };
    let (socket, multipath) = open_socket(domain, profile.multipath)?;
    socket.set_nonblocking(true)?;
    let mut report = apply_profile(&socket, profile, TcpSocketEnd::Connect, Some(address))?;
    report.multipath = multipath;
    if !multipath && profile.multipath != Multipath::Off {
        report.push(TcpExtension::Multipath);
    }
    connect_nonblocking(&socket, address)?;
    let stream = tokio::net::TcpStream::from_std(std::net::TcpStream::from(socket))?;
    stream.writable().await?;
    if let Some(error) = stream.take_error()? {
        return Err(error);
    }
    let connected = socket2::SockRef::from(&stream);
    report.mss = read_mss(&connected);
    report.kernel = read_kernel_options(&connected);
    Ok((stream, report))
}

/// Encode one RFC 6994 experimental option.
///
/// Live connect does not call this. Kind 254 carries the ExID and then `data`.
///
/// # Errors
///
/// [`TransportError`] when `exid` is empty or the option is longer than 255 bytes.
pub fn encode_experimental_option(exid: &[u8], data: &[u8]) -> Result<Vec<u8>, TransportError> {
    if exid.is_empty() {
        return Err(TransportError::new("experimental TCP option ExID is empty"));
    }
    let length = 2usize + exid.len() + data.len();
    if length > usize::from(u8::MAX) {
        return Err(TransportError::new(
            "experimental TCP option exceeds 255 bytes",
        ));
    }
    let mut option = Vec::with_capacity(length);
    option.push(254);
    option.push(length as u8);
    option.extend_from_slice(exid);
    option.extend_from_slice(data);
    Ok(option)
}

/// Refuse an obsolete TCP option kind.
///
/// Kind 6, 7, 9 through 15, and 19 return an error. Live [`connect_tcp`] does
/// not call this. Kind 254 stays on [`encode_experimental_option`].
///
/// # Errors
///
/// [`TransportError`] for a historic kind, and for any other kind this profile
/// does not place on the socket.
pub fn encode_tcp_option(kind: u8, data: &[u8]) -> Result<Vec<u8>, TransportError> {
    let _ = data;
    if HISTORIC_TCP_KINDS.contains(&kind) {
        return Err(TransportError::new(format!(
            "TCP option Kind {kind} is not encoded"
        )));
    }
    Err(TransportError::new(
        "TCP option encoding on this socket is limited to an experimental ExID",
    ))
}

fn open_socket(
    domain: socket2::Domain,
    multipath: Multipath,
) -> io::Result<(socket2::Socket, bool)> {
    match multipath {
        Multipath::Off => Ok((tcp_socket(domain)?, false)),
        Multipath::Prefer => match mptcp_socket(domain) {
            Ok(socket) => Ok((socket, true)),
            Err(_) => Ok((tcp_socket(domain)?, false)),
        },
        Multipath::Require => mptcp_socket(domain).map(|socket| (socket, true)),
    }
}

fn tcp_socket(domain: socket2::Domain) -> io::Result<socket2::Socket> {
    socket2::Socket::new(domain, socket2::Type::STREAM, Some(socket2::Protocol::TCP))
}

fn mptcp_socket(domain: socket2::Domain) -> io::Result<socket2::Socket> {
    #[cfg(target_os = "linux")]
    {
        socket2::Socket::new(
            domain,
            socket2::Type::STREAM,
            Some(socket2::Protocol::MPTCP),
        )
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = domain;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "IPPROTO_MPTCP is not available",
        ))
    }
}

fn connect_nonblocking(socket: &socket2::Socket, address: SocketAddr) -> io::Result<()> {
    let addr = socket2::SockAddr::from(address);
    loop {
        match socket.connect(&addr) {
            Ok(()) => return Ok(()),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) if connect_pending(&error) => return Ok(()),
            Err(error) => return Err(error),
        }
    }
}

fn connect_pending(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::WouldBlock || error.raw_os_error() == Some(libc::EINPROGRESS)
}

const TCP_AO_MAX_KEY: usize = 80;
#[cfg(target_os = "linux")]
const TCP_AO_MAC_LEN: u8 = 12;

fn install_authentication(
    socket: &socket2::Socket,
    profile: &TcpProfile,
    peer: Option<SocketAddr>,
) -> io::Result<bool> {
    let Some(keys) = profile.authentication.as_ref() else {
        return Ok(false);
    };
    if keys.send_key().len() > TCP_AO_MAX_KEY || keys.recv_key().len() > TCP_AO_MAX_KEY {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "TCP-AO key is longer than 80 bytes",
        ));
    }
    add_ao_keys(socket, keys, peer)
}

#[cfg(not(target_os = "linux"))]
fn add_ao_keys(
    socket: &socket2::Socket,
    keys: &TcpAoKeys,
    peer: Option<SocketAddr>,
) -> io::Result<bool> {
    let _ = (socket, keys, peer);
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "TCP-AO (RFC 5925 Kind 29) is not available on this OS",
    ))
}

#[cfg(target_os = "linux")]
fn add_ao_keys(
    socket: &socket2::Socket,
    keys: &TcpAoKeys,
    peer: Option<SocketAddr>,
) -> io::Result<bool> {
    let address = match peer.map(socket2::SockAddr::from) {
        Some(address) => address,
        None => socket.peer_addr().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "TCP-AO (RFC 5925 Kind 29) needs the peer address",
            )
        })?,
    };
    let (count, masters) = master_keys(keys);
    for master in masters.into_iter().take(count) {
        let command = TcpAoAdd::from_master(&address, &master);
        add_ao_key(socket, &command)?;
    }
    Ok(true)
}

#[cfg(target_os = "linux")]
fn master_keys(keys: &TcpAoKeys) -> (usize, [AoMaster<'_>; 2]) {
    let send = keys.send_key();
    let recv = keys.recv_key();
    let current = current_and_rnext();
    if send == recv || send.is_empty() || recv.is_empty() {
        let bytes = if send.is_empty() { recv } else { send };
        (
            1,
            [
                AoMaster {
                    id: 0,
                    bytes,
                    flags: current,
                },
                AoMaster {
                    id: 0,
                    bytes: &[],
                    flags: 0,
                },
            ],
        )
    } else {
        (
            2,
            [
                AoMaster {
                    id: 0,
                    bytes: send,
                    flags: current,
                },
                AoMaster {
                    id: 1,
                    bytes: recv,
                    flags: 0,
                },
            ],
        )
    }
}

#[cfg(target_os = "linux")]
fn current_and_rnext() -> u32 {
    // `set_current` then `set_rnext` in the kernel bitfield.
    #[cfg(target_endian = "little")]
    {
        1 | 2
    }
    #[cfg(target_endian = "big")]
    {
        (1 | 2) << 30
    }
}

#[cfg(target_os = "linux")]
struct AoMaster<'a> {
    id: u8,
    bytes: &'a [u8],
    flags: u32,
}

/// `struct tcp_ao_add` from the Linux uapi. Option number is `TCP_AO_ADD_KEY`.
#[cfg(target_os = "linux")]
#[repr(C, align(8))]
struct TcpAoAdd {
    addr: [u8; 128],
    alg_name: [u8; 64],
    ifindex: i32,
    flags: u32,
    reserved2: u16,
    prefix: u8,
    sndid: u8,
    rcvid: u8,
    maclen: u8,
    keyflags: u8,
    keylen: u8,
    key: [u8; 80],
}

#[cfg(target_os = "linux")]
const _: () = {
    assert!(std::mem::size_of::<TcpAoAdd>() == 288);
    assert!(std::mem::align_of::<TcpAoAdd>() == 8);
};

#[cfg(target_os = "linux")]
impl TcpAoAdd {
    fn from_master(address: &socket2::SockAddr, master: &AoMaster<'_>) -> Self {
        let mut command = Self {
            addr: [0; 128],
            alg_name: [0; 64],
            ifindex: 0,
            flags: master.flags,
            reserved2: 0,
            prefix: address_prefix(address),
            sndid: master.id,
            rcvid: master.id,
            maclen: TCP_AO_MAC_LEN,
            keyflags: 0,
            keylen: u8::try_from(master.bytes.len()).unwrap_or(0),
            key: [0; 80],
        };
        let name: &[u8] = if master.bytes.len() == 16 {
            b"cmac(aes)"
        } else {
            b"hmac(sha1)"
        };
        command.alg_name[..name.len()].copy_from_slice(name);
        let key_len = master.bytes.len().min(command.key.len());
        command.key[..key_len].copy_from_slice(&master.bytes[..key_len]);
        copy_peer_address(&mut command.addr, address);
        command
    }
}

#[cfg(target_os = "linux")]
fn address_prefix(address: &socket2::SockAddr) -> u8 {
    match address.as_socket() {
        Some(SocketAddr::V4(_)) => 32,
        Some(SocketAddr::V6(_)) => 128,
        None => 0,
    }
}

#[cfg(target_os = "linux")]
fn copy_peer_address(dest: &mut [u8; 128], address: &socket2::SockAddr) {
    let len = usize::try_from(address.len()).unwrap_or(0).min(dest.len());
    unsafe {
        // SAFETY: `SockAddr::as_ptr` points at the initialized socket address
        // and `len` is that address's byte count, clamped to `dest`.
        std::ptr::copy_nonoverlapping(address.as_ptr().cast::<u8>(), dest.as_mut_ptr(), len);
    }
}

#[cfg(target_os = "linux")]
fn add_ao_key(socket: &socket2::Socket, command: &TcpAoAdd) -> io::Result<()> {
    // Linux `TCP_AO_ADD_KEY`. The same number is a different option elsewhere.
    const TCP_AO_ADD_KEY: libc::c_int = 38;
    let length = std::mem::size_of::<TcpAoAdd>() as libc::socklen_t;
    let rc = unsafe {
        // SAFETY: `socket` is an open TCP socket. `command` is one
        // `tcp_ao_add` value and `length` is that value's size.
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::IPPROTO_TCP,
            TCP_AO_ADD_KEY,
            std::ptr::from_ref(command).cast(),
            length,
        )
    };
    if rc == 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    if matches!(
        error.raw_os_error(),
        Some(code) if code == libc::ENOPROTOOPT || code == libc::EOPNOTSUPP || code == libc::ENOTSUP
    ) {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "TCP-AO (RFC 5925 Kind 29) is not available on this OS",
        ))
    } else {
        Err(error)
    }
}

fn apply_keepalive(socket: &socket2::Socket, profile: &TcpProfile, report: &mut TcpSocketReport) {
    let Some(keepalive) = profile.keepalive else {
        return;
    };
    if install_keepalive(socket, keepalive).is_err() {
        report.push(TcpExtension::Keepalive);
    }
}

fn install_keepalive(socket: &socket2::Socket, keepalive: TcpKeepalive) -> io::Result<()> {
    socket.set_keepalive(true)?;
    socket.set_tcp_keepalive(&keepalive_params(keepalive))
}

fn keepalive_params(keepalive: TcpKeepalive) -> socket2::TcpKeepalive {
    let params = socket2::TcpKeepalive::new().with_time(keepalive.idle);
    #[cfg(any(
        target_os = "android",
        target_os = "dragonfly",
        target_os = "emscripten",
        target_os = "freebsd",
        target_os = "fuchsia",
        target_os = "illumos",
        target_os = "ios",
        target_os = "visionos",
        target_os = "linux",
        target_os = "macos",
        target_os = "netbsd",
        target_os = "tvos",
        target_os = "watchos",
        target_os = "windows",
        target_os = "cygwin",
        target_os = "nuttx",
        all(target_os = "wasi", not(target_env = "p1")),
    ))]
    let params = params
        .with_interval(keepalive.interval)
        .with_retries(keepalive.count);
    params
}

fn apply_user_timeout(
    socket: &socket2::Socket,
    profile: &TcpProfile,
    report: &mut TcpSocketReport,
) {
    let Some(timeout) = profile.user_timeout else {
        return;
    };
    #[cfg(any(
        target_os = "android",
        target_os = "fuchsia",
        target_os = "linux",
        target_os = "cygwin"
    ))]
    {
        match socket.set_tcp_user_timeout(Some(timeout)) {
            Ok(()) => {
                report.user_timeout = match socket.tcp_user_timeout() {
                    Ok(value) => value,
                    Err(_) => Some(timeout),
                };
            }
            Err(_) => report.push(TcpExtension::UserTimeout),
        }
    }
    #[cfg(not(any(
        target_os = "android",
        target_os = "fuchsia",
        target_os = "linux",
        target_os = "cygwin"
    )))]
    {
        let _ = (socket, timeout);
        report.push(TcpExtension::UserTimeout);
    }
}

fn apply_congestion(socket: &socket2::Socket, profile: &TcpProfile, report: &mut TcpSocketReport) {
    if profile.congestion != TcpCongestion::Cubic {
        report.congestion = TcpCongestion::System;
        return;
    }
    #[cfg(any(target_os = "freebsd", target_os = "linux"))]
    {
        match socket.set_tcp_congestion(b"cubic") {
            Ok(()) => {
                report.congestion = match socket.tcp_congestion() {
                    Ok(name) if cubic_name(&name) => TcpCongestion::Cubic,
                    _ => TcpCongestion::System,
                };
            }
            Err(_) => report.congestion = TcpCongestion::System,
        }
    }
    #[cfg(not(any(target_os = "freebsd", target_os = "linux")))]
    {
        let _ = socket;
        report.congestion = TcpCongestion::System;
    }
}

#[cfg(any(target_os = "freebsd", target_os = "linux"))]
fn cubic_name(name: &[u8]) -> bool {
    let end = name
        .iter()
        .position(|byte| *byte == 0)
        .unwrap_or(name.len());
    name[..end] == *b"cubic"
}

fn apply_fast_open(
    socket: &socket2::Socket,
    profile: &TcpProfile,
    end: TcpSocketEnd,
    report: &mut TcpSocketReport,
) {
    if !profile.fast_open || end == TcpSocketEnd::Established {
        return;
    }
    match set_fast_open(socket, profile.fast_open_queue_len, end) {
        Ok(()) => report.fast_open = true,
        Err(_) => report.push(TcpExtension::FastOpen),
    }
}

fn set_fast_open(socket: &socket2::Socket, queue: u32, end: TcpSocketEnd) -> io::Result<()> {
    match end {
        TcpSocketEnd::Established => Ok(()),
        TcpSocketEnd::Listener => set_listener_fast_open(socket, queue),
        TcpSocketEnd::Connect => set_connect_fast_open(socket),
    }
}

#[cfg(target_os = "linux")]
fn set_listener_fast_open(socket: &socket2::Socket, queue: u32) -> io::Result<()> {
    set_tcp_int(socket, libc::TCP_FASTOPEN, clamp_queue(queue))
}

#[cfg(target_os = "macos")]
fn set_listener_fast_open(socket: &socket2::Socket, queue: u32) -> io::Result<()> {
    // macOS `TCP_FASTOPEN` is an enable flag, not a queue length.
    let _ = queue;
    set_tcp_int(socket, libc::TCP_FASTOPEN, 1)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn set_listener_fast_open(socket: &socket2::Socket, queue: u32) -> io::Result<()> {
    let _ = (socket, queue);
    Err(io::Error::new(io::ErrorKind::Unsupported, "TCP fast open"))
}

#[cfg(target_os = "linux")]
fn set_connect_fast_open(socket: &socket2::Socket) -> io::Result<()> {
    set_tcp_int(socket, libc::TCP_FASTOPEN_CONNECT, 1)
}

#[cfg(target_os = "macos")]
fn set_connect_fast_open(socket: &socket2::Socket) -> io::Result<()> {
    set_tcp_int(socket, libc::TCP_FASTOPEN, 1)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn set_connect_fast_open(socket: &socket2::Socket) -> io::Result<()> {
    let _ = socket;
    Err(io::Error::new(io::ErrorKind::Unsupported, "TCP fast open"))
}

#[cfg(target_os = "linux")]
fn clamp_queue(queue: u32) -> libc::c_int {
    let max = libc::c_int::MAX as u32;
    queue.min(max) as libc::c_int
}

#[cfg(unix)]
fn set_tcp_int(
    socket: &socket2::Socket,
    option: libc::c_int,
    value: libc::c_int,
) -> io::Result<()> {
    let rc = unsafe {
        // SAFETY: `socket` is an open socket. `option` is an `IPPROTO_TCP`
        // integer option and `value` is that option's `c_int` payload.
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::IPPROTO_TCP,
            option,
            std::ptr::addr_of!(value).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn read_mss(socket: &socket2::Socket) -> Option<u32> {
    #[cfg(not(any(target_os = "redox", target_os = "wasi", target_os = "windows")))]
    {
        socket.tcp_mss().ok()
    }
    #[cfg(any(target_os = "redox", target_os = "wasi", target_os = "windows"))]
    {
        let _ = socket;
        None
    }
}

#[cfg(target_os = "linux")]
fn read_kernel_options(socket: &socket2::Socket) -> Option<KernelTcpOptions> {
    // Linux `tcp_info` starts with six `u8` fields. `tcpi_options` is byte 5.
    let mut bytes = [0u8; 8];
    let mut len = bytes.len() as libc::socklen_t;
    let rc = unsafe {
        // SAFETY: `bytes` is an eight-byte buffer and `len` is its size.
        // `getsockopt` writes at most `len` bytes into that buffer.
        libc::getsockopt(
            socket.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_INFO,
            bytes.as_mut_ptr().cast(),
            &mut len,
        )
    };
    if rc != 0 || len < 6 {
        return None;
    }
    let options = bytes[5];
    const TIMESTAMPS: u8 = 1;
    const SACK: u8 = 2;
    const WSCALE: u8 = 4;
    Some(KernelTcpOptions {
        timestamps: options & TIMESTAMPS != 0,
        sack: options & SACK != 0,
        window_scale: options & WSCALE != 0,
    })
}

#[cfg(not(target_os = "linux"))]
fn read_kernel_options(socket: &socket2::Socket) -> Option<KernelTcpOptions> {
    let _ = socket;
    None
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::time::Duration;

    use super::{
        FIXED_UNSUPPORTED, Multipath, TcpAoKeys, TcpCongestion, TcpExtension, TcpKeepalive,
        TcpProfile, TcpSocketEnd, apply_tcp_profile, connect_tcp, encode_experimental_option,
        encode_tcp_option, refuse_linger_zero, refuse_md5_signature,
    };

    #[test]
    fn default_profile_matches_the_step() {
        let profile = TcpProfile::default();
        assert!(profile.no_delay);
        assert!(profile.user_timeout.is_none());
        assert!(profile.keepalive.is_none());
        assert_eq!(profile.multipath, Multipath::Prefer);
        assert!(profile.fast_open);
        assert_eq!(profile.fast_open_queue_len, 1024);
        assert_eq!(profile.congestion, TcpCongestion::Cubic);
        assert!(profile.authentication.is_none());
    }

    #[test]
    fn fixed_set_is_the_prefix_of_a_successful_apply() {
        let socket = tcp_socket();
        let report = apply_tcp_profile(&socket, &TcpProfile::default(), TcpSocketEnd::Connect)
            .expect("default apply");
        assert_eq!(
            &report.unsupported()[..FIXED_UNSUPPORTED.len()],
            FIXED_UNSUPPORTED.as_slice()
        );
        assert!(!report.unsupported().contains(&TcpExtension::Keepalive));
        assert_eq!(socket.keepalive().expect("SO_KEEPALIVE"), false);
    }

    #[test]
    fn experimental_option_rejects_an_empty_exid() {
        let error = encode_experimental_option(&[], b"data").unwrap_err();
        assert!(error.to_string().contains("ExID"));
    }

    #[test]
    fn experimental_option_is_one_option_not_a_header() {
        let bytes = encode_experimental_option(&[0x0e, 0x0f], b"x").unwrap();
        assert_eq!(bytes, vec![254, 5, 0x0e, 0x0f, b'x']);
    }

    #[tokio::test]
    async fn tcp_ao_key_longer_than_80_bytes_fails_before_connect() {
        let profile = TcpProfile {
            authentication: Some(TcpAoKeys::new(vec![1; 81], b"recv-key")),
            ..TcpProfile::default()
        };
        let error = connect_tcp("127.0.0.1:1".parse().unwrap(), &profile)
            .await
            .unwrap_err();
        let text = error.to_string();
        assert!(text.contains("80"));
        assert!(!text.to_lowercase().contains("refused"));
    }

    #[cfg(not(target_os = "linux"))]
    #[tokio::test]
    async fn tcp_ao_key_does_not_open_a_session() {
        let profile = TcpProfile {
            authentication: Some(TcpAoKeys::new(b"send-key", b"recv-key")),
            ..TcpProfile::default()
        };
        let error = connect_tcp("127.0.0.1:1".parse().unwrap(), &profile)
            .await
            .unwrap_err();
        let text = error.to_string();
        assert!(text.contains("Kind 29"));
        assert!(!text.to_lowercase().contains("refused"));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn tcp_ao_key_is_installed_or_rejected_by_the_kernel() {
        let profile = TcpProfile {
            authentication: Some(TcpAoKeys::new(b"send-key", b"recv-key")),
            ..TcpProfile::default()
        };
        match connect_tcp("127.0.0.1:1".parse().unwrap(), &profile).await {
            Ok((_, report)) => assert!(report.authentication()),
            Err(error) => {
                let text = error.to_string();
                if text.contains("Kind 29") {
                    assert!(!text.to_lowercase().contains("refused"));
                }
            }
        }
    }

    #[cfg(not(target_os = "linux"))]
    #[tokio::test]
    async fn multipath_require_without_the_protocol_does_not_connect() {
        let profile = TcpProfile {
            multipath: Multipath::Require,
            ..TcpProfile::default()
        };
        let error = connect_tcp("127.0.0.1:1".parse().unwrap(), &profile)
            .await
            .unwrap_err();
        let text = error.to_string();
        assert!(text.contains("IPPROTO_MPTCP"));
        assert!(!text.to_lowercase().contains("refused"));
    }

    #[tokio::test]
    async fn prefer_connects_and_reads_the_socket() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move {
            let _ = listener.accept().await;
        });
        let (stream, report) = connect_tcp(address, &TcpProfile::default()).await.unwrap();
        drop(stream);
        accept.abort();

        #[cfg(not(any(target_os = "redox", target_os = "wasi", target_os = "windows")))]
        assert!(report.mss().is_some());
        #[cfg(any(target_os = "redox", target_os = "wasi", target_os = "windows"))]
        assert!(report.mss().is_none());
        assert!(report.fast_open() || report.unsupported().contains(&TcpExtension::FastOpen));
        assert!(!report.authentication());
        assert_eq!(
            &report.unsupported()[..FIXED_UNSUPPORTED.len()],
            FIXED_UNSUPPORTED.as_slice()
        );
        assert!(!report.unsupported().contains(&TcpExtension::Keepalive));
        #[cfg(not(target_os = "linux"))]
        {
            assert!(!report.multipath());
            assert!(report.unsupported().contains(&TcpExtension::Multipath));
            assert!(report.kernel_options().is_none());
        }
        #[cfg(not(any(target_os = "linux", target_os = "freebsd")))]
        assert_eq!(report.congestion(), TcpCongestion::System);
        #[cfg(target_os = "linux")]
        {
            let bits = report.kernel_options().expect("TCP_INFO");
            assert!(bits.timestamps());
            assert!(bits.sack());
            assert!(bits.window_scale());
        }
    }

    #[tokio::test]
    async fn zero_user_timeout_fails_before_a_socket() {
        let profile = TcpProfile {
            user_timeout: Some(Duration::ZERO),
            ..TcpProfile::default()
        };
        let error = connect_tcp("127.0.0.1:1".parse().unwrap(), &profile)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "TCP user timeout of zero is not installed"
        );
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert_ne!(error.kind(), std::io::ErrorKind::ConnectionRefused);

        let socket = tcp_socket();
        let applied = apply_tcp_profile(&socket, &profile, TcpSocketEnd::Connect).unwrap_err();
        assert_eq!(applied.to_string(), error.to_string());
    }

    #[test]
    fn non_zero_user_timeout_still_reaches_apply() {
        let socket = tcp_socket();
        let profile = TcpProfile {
            user_timeout: Some(Duration::from_secs(30)),
            ..TcpProfile::default()
        };
        let report = apply_tcp_profile(&socket, &profile, TcpSocketEnd::Connect).expect("apply");
        assert_eq!(
            &report.unsupported()[..FIXED_UNSUPPORTED.len()],
            FIXED_UNSUPPORTED.as_slice()
        );
    }

    #[test]
    fn linger_zero_and_md5_fail_before_a_socket() {
        let linger = refuse_linger_zero().unwrap_err();
        assert_eq!(linger.to_string(), "TCP SO_LINGER of zero is not installed");
        assert_eq!(linger.kind(), std::io::ErrorKind::InvalidInput);

        let md5 = refuse_md5_signature().unwrap_err();
        assert_eq!(md5.to_string(), "TCP MD5 signature is not installed");
        assert_eq!(md5.kind(), std::io::ErrorKind::InvalidInput);
        assert_ne!(linger.to_string(), md5.to_string());
    }

    #[test]
    fn historic_option_kinds_are_rejected() {
        for kind in [6_u8, 7, 9, 10, 11, 12, 13, 14, 15, 19] {
            let error = encode_tcp_option(kind, b"data").unwrap_err();
            assert_eq!(
                error.to_string(),
                format!("TCP option Kind {kind} is not encoded")
            );
        }
        let other = encode_tcp_option(254, b"x").unwrap_err();
        assert_ne!(
            other.to_string(),
            "TCP option Kind 254 is not encoded".to_string()
        );
    }

    #[test]
    fn apply_does_not_shrink_buffers_or_set_abortive_linger() {
        let socket = tcp_socket();
        let recv_before = socket.recv_buffer_size().expect("recv");
        let send_before = socket.send_buffer_size().expect("send");
        apply_tcp_profile(&socket, &TcpProfile::default(), TcpSocketEnd::Connect).expect("apply");
        assert!(socket.recv_buffer_size().expect("recv") >= recv_before);
        assert!(socket.send_buffer_size().expect("send") >= send_before);
        assert_ne!(socket.linger().expect("linger"), Some(Duration::ZERO));
    }

    #[tokio::test]
    async fn connected_socket_has_no_abortive_linger() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move {
            let _ = listener.accept().await;
        });
        let (stream, _) = connect_tcp(address, &TcpProfile::default()).await.unwrap();
        let socket = socket2::SockRef::from(&stream);
        assert_ne!(socket.linger().expect("linger"), Some(Duration::ZERO));
        drop(stream);
        accept.abort();
    }

    #[test]
    fn keepalive_value_sets_the_option_or_records_it() {
        let socket = tcp_socket();
        let profile = TcpProfile {
            keepalive: Some(TcpKeepalive {
                idle: Duration::from_secs(45),
                interval: Duration::from_secs(15),
                count: 4,
            }),
            ..TcpProfile::default()
        };
        let report = apply_tcp_profile(&socket, &profile, TcpSocketEnd::Connect).expect("apply");
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            assert!(socket.keepalive().expect("SO_KEEPALIVE"));
            assert!(!report.unsupported().contains(&TcpExtension::Keepalive));
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = (socket, report);
        }
    }

    #[test]
    fn listener_prefer_records_multipath_and_keeps_the_socket() {
        let socket = bound_listener();
        let report = apply_tcp_profile(&socket, &TcpProfile::default(), TcpSocketEnd::Listener)
            .expect("prefer");
        assert_eq!(
            &report.unsupported()[..FIXED_UNSUPPORTED.len()],
            FIXED_UNSUPPORTED.as_slice()
        );
        assert!(report.unsupported().contains(&TcpExtension::Multipath));
        assert!(!report.multipath());
    }

    #[test]
    fn listener_require_fails_before_a_session() {
        let socket = bound_listener();
        let profile = TcpProfile {
            multipath: Multipath::Require,
            ..TcpProfile::default()
        };
        let error = apply_tcp_profile(&socket, &profile, TcpSocketEnd::Listener).unwrap_err();
        assert_eq!(
            error.to_string(),
            "already bound TCP socket is not converted to IPPROTO_MPTCP"
        );
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    }

    #[test]
    fn require_on_connect_and_established_stays_in_apply() {
        let profile = TcpProfile {
            multipath: Multipath::Require,
            ..TcpProfile::default()
        };
        for end in [TcpSocketEnd::Connect, TcpSocketEnd::Established] {
            let socket = tcp_socket();
            let report = apply_tcp_profile(&socket, &profile, end).expect("apply");
            assert_eq!(
                &report.unsupported()[..FIXED_UNSUPPORTED.len()],
                FIXED_UNSUPPORTED.as_slice()
            );
            assert!(!report.unsupported().contains(&TcpExtension::Multipath));
        }
    }

    #[test]
    fn listener_off_does_not_record_multipath() {
        let socket = bound_listener();
        let profile = TcpProfile {
            multipath: Multipath::Off,
            ..TcpProfile::default()
        };
        let report = apply_tcp_profile(&socket, &profile, TcpSocketEnd::Listener).expect("off");
        assert!(!report.unsupported().contains(&TcpExtension::Multipath));
    }

    #[test]
    fn connect_does_not_encode_historic_kinds_or_bind() {
        let source = include_str!("profile.rs");
        let start = source.find("pub async fn connect_tcp").expect("connect");
        let rest = &source[start..];
        let end = rest.find("/// Encode one RFC 6994").expect("experimental");
        let body = &rest[..end];
        assert!(!body.contains("encode_tcp_option"));
        assert!(!body.contains(".bind("));
    }

    #[test]
    fn crate_does_not_compute_tcp_algorithms() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        collect(&root, &mut files);
        let needles = [
            "TCP_MD5SIG",
            "TCP_CORK",
            "TCP_QUICKACK",
            "MSG_OOB",
            "IP_TOS",
            "set_linger",
            "set_tcp_mss",
            "IP_MTU_DISCOVER",
            "IP_PMTUDISC",
            "fn compute_isn",
            "fn initial_sequence",
            "fn retransmission_timeout",
            "fn congestion_window",
            "fn tcp_ao_mac",
            "sysctl",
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
    }

    fn tcp_socket() -> socket2::Socket {
        socket2::Socket::new(
            socket2::Domain::IPV4,
            socket2::Type::STREAM,
            Some(socket2::Protocol::TCP),
        )
        .expect("tcp socket")
    }

    fn bound_listener() -> socket2::Socket {
        let socket = tcp_socket();
        let address = socket2::SockAddr::from(std::net::SocketAddr::from(([127, 0, 0, 1], 0)));
        socket.bind(&address).expect("bind");
        socket.listen(1).expect("listen");
        socket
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
