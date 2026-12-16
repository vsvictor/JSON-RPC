//! libsrt socket for `srt` and `ws-srt`.
//!
//! [`apply_srt_profile`] sets socket options before `srt_connect`,
//! `srt_listen`, or `srt_connect_group`. libsrt builds the Handshake
//! Extension blocks. One `srt_sendmsg` is one message: a JSON document on
//! raw `srt`, or one `WSU2` frame on `ws-srt`. The stream flag stays off.

use std::{
    ffi::CStr,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{Mutex, OnceLock},
    task::{Context, Poll},
    time::Duration,
};

use json_rpc_core::MAX_MESSAGE_BYTES;
use socket2::SockAddr;

use libsrt_sys as sys;

const POLL_WAIT: Duration = Duration::from_millis(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(4);
const CONN_TIMEOUT_MS: i32 = 3_000;
const PEER_IDLE_MS: i32 = 5_000;
const LISTEN_BACKLOG: i32 = 128;
const FIRST_MESSAGE: usize = 64 * 1024;
const INT_WIDTH: i32 = 4;

type Wait = Pin<Box<tokio::time::Sleep>>;

/// Stream id the listener treats as a raw JSON message.
pub const RAW_SRT_STREAM_ID: &str = "json-rpc/srt/1";

/// Stream id the listener treats as one `WSU2` frame.
pub const WS_SRT_STREAM_ID: &str = "json-rpc/ws-srt/1";

/// Which application frame an accepted stream id selects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SrtApplication {
    /// One libsrt message is one JSON document.
    Raw,
    /// One libsrt message is one `WSU2` frame.
    WebSocket,
}

impl SrtApplication {
    /// Empty and [`RAW_SRT_STREAM_ID`] are raw. [`WS_SRT_STREAM_ID`] is `WSU2`.
    ///
    /// Any other id is not an application frame. The listener closes that socket.
    pub fn from_stream_id(id: &str) -> Option<Self> {
        if id.is_empty() || id == RAW_SRT_STREAM_ID {
            Some(Self::Raw)
        } else if id == WS_SRT_STREAM_ID {
            Some(Self::WebSocket)
        } else {
            None
        }
    }
}

/// Handshake Extension command libsrt may carry in the Conclusion packet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SrtHandshakeExtension {
    /// `SRT_CMD_HSREQ` / `SRT_CMD_HSRSP`.
    Handshake,
    /// `SRT_CMD_KMREQ` / `SRT_CMD_KMRSP`.
    KeyMaterial,
    /// `SRT_CMD_SID`.
    StreamId,
    /// `SRT_CMD_CONGESTION`.
    Congestion,
    /// `SRT_CMD_FILTER`.
    PacketFilter,
    /// `SRT_CMD_GROUP`.
    Group,
}

/// `SRTO_CONGESTION` name. The controller stays inside libsrt.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum SrtCongestion {
    /// `SRTT_LIVE` and `"live"`.
    #[default]
    Live,
    /// `SRTT_FILE` and `"file"`. Message boundaries stay on.
    File,
}

/// Whether connect opens one socket or a libsrt group.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum SrtGroupMode {
    /// One socket. `SRTO_GROUPCONNECT` stays off.
    #[default]
    Off,
    /// Try a group. Without bonding, connect the first address.
    Prefer,
    /// A group is required. Without bonding, connect fails.
    Require,
}

/// `SRT_GTYPE_BROADCAST` or `SRT_GTYPE_BACKUP`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum SrtGroupType {
    /// `SRT_GTYPE_BROADCAST`.
    Broadcast,
    /// `SRT_GTYPE_BACKUP`.
    #[default]
    Backup,
}

/// Options applied before the libsrt handshake.
///
/// The passphrase is not a field. `connect` and `bind` take it separately.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SrtProfile {
    /// `SRTO_RCVLATENCY` and `SRTO_PEERLATENCY`.
    pub latency: Duration,
    /// Live or file congestion.
    pub congestion: SrtCongestion,
    /// `SRTO_PBKEYLEN`: 16, 24, or 32.
    pub pbkeylen: i32,
    /// `SRTO_PACKETFILTER`. Empty skips the option.
    pub packet_filter: Option<String>,
    /// Group connect mode.
    pub group: SrtGroupMode,
    /// Group type used when [`SrtGroupMode`] is not [`SrtGroupMode::Off`].
    pub group_type: SrtGroupType,
}

impl Default for SrtProfile {
    fn default() -> Self {
        Self {
            latency: Duration::from_millis(120),
            congestion: SrtCongestion::Live,
            pbkeylen: 32,
            packet_filter: None,
            group: SrtGroupMode::Off,
            group_type: SrtGroupType::Backup,
        }
    }
}

/// Snapshot of the options libsrt accepted.
///
/// Fields stay private so a caller cannot change the snapshot. The passphrase
/// is not included.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SrtSocketReport {
    peer_version: Option<u32>,
    latency_ms: u32,
    congestion: SrtCongestion,
    encrypted: bool,
    stream_id: String,
    packet_filter: bool,
    group: bool,
    tlpktdrop: bool,
    unsupported: Vec<SrtHandshakeExtension>,
}

impl SrtSocketReport {
    /// `SRTO_PEERVERSION` after the handshake, when libsrt returns it.
    pub fn peer_version(&self) -> Option<u32> {
        self.peer_version
    }

    /// `SRTO_RCVLATENCY` in milliseconds.
    pub fn latency_ms(&self) -> u32 {
        self.latency_ms
    }

    /// Congestion name read back, or the one the profile requested.
    pub fn congestion(&self) -> SrtCongestion {
        self.congestion
    }

    /// `SRTO_ENFORCEDENCRYPTION` is on for this socket.
    pub fn encrypted(&self) -> bool {
        self.encrypted
    }

    /// `SRTO_STREAMID` read back from the socket.
    pub fn stream_id(&self) -> &str {
        &self.stream_id
    }

    /// A packet filter string was accepted.
    pub fn packet_filter(&self) -> bool {
        self.packet_filter
    }

    /// This socket is a libsrt group connection.
    pub fn group(&self) -> bool {
        self.group
    }

    /// `SRTO_TLPKTDROP` read back from the socket.
    pub fn tlpktdrop(&self) -> bool {
        self.tlpktdrop
    }

    /// Extensions this call could not install.
    pub fn unsupported(&self) -> &[SrtHandshakeExtension] {
        &self.unsupported
    }

    fn note(&mut self, extension: SrtHandshakeExtension) {
        if !self.unsupported.contains(&extension) {
            self.unsupported.push(extension);
        }
    }
}

/// Listening libsrt socket.
pub struct SrtListener {
    socket: NativeSocket,
    local_addr: SocketAddr,
    profile: SrtProfile,
    unsupported: Vec<SrtHandshakeExtension>,
    packet_filter: bool,
}

impl SrtListener {
    /// Bind `address` and listen with the default profile.
    ///
    /// `passphrase` is 10 to 79 bytes and contains no NUL.
    ///
    /// # Errors
    ///
    /// Returns an error when the passphrase or the profile is rejected, when
    /// libsrt fails to start, or when bind or listen fails.
    pub fn bind(address: SocketAddr, passphrase: &str) -> io::Result<Self> {
        Self::bind_with(address, passphrase, &SrtProfile::default())
    }

    /// Bind `address` and listen after [`apply_srt_profile`].
    ///
    /// # Errors
    ///
    /// Returns an error when the passphrase or the profile is rejected, when
    /// libsrt fails to start, or when bind or listen fails.
    pub fn bind_with(
        address: SocketAddr,
        passphrase: &str,
        profile: &SrtProfile,
    ) -> io::Result<Self> {
        reject_passphrase(passphrase)?;
        reject_profile(profile, "")?;
        let mut socket = NativeSocket::create()?;
        if address.is_ipv6() {
            socket.set_int(sys::SRT_SOCKOPT_SRTO_IPV6ONLY, 1)?;
        }
        let applied = apply_srt_profile(&socket, profile, "", passphrase, true)?;
        socket.bind_and_listen(address)?;
        let local_addr = socket.local_addr()?;
        Ok(Self {
            socket,
            local_addr,
            profile: profile.clone(),
            unsupported: applied.unsupported,
            packet_filter: applied.packet_filter,
        })
    }

    /// Address `bind` selected, including an ephemeral port.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Accept one connected socket.
    ///
    /// # Errors
    ///
    /// Returns an error when the listener socket fails. A pending handshake
    /// waits inside this call.
    pub async fn accept(&self) -> io::Result<SrtAccepted> {
        loop {
            if let Some(accepted) = self.socket.try_accept()? {
                let report = accepted.snapshot(
                    &self.profile,
                    "",
                    self.unsupported.clone(),
                    self.packet_filter,
                    false,
                );
                let stream_id = report.stream_id().to_owned();
                return Ok(SrtAccepted {
                    stream: accepted,
                    stream_id,
                    report,
                });
            }
            tokio::time::sleep(POLL_WAIT).await;
        }
    }
}

/// One accepted socket plus the stream id libsrt reported.
pub struct SrtAccepted {
    stream: SrtStream,
    stream_id: String,
    report: SrtSocketReport,
}

impl SrtAccepted {
    /// `SRTO_STREAMID` on this socket. Empty when the caller set none.
    pub fn stream_id(&self) -> &str {
        &self.stream_id
    }

    /// Options read back after accept.
    pub fn report(&self) -> &SrtSocketReport {
        &self.report
    }

    /// Split the reader and the writer.
    pub fn into_split(self) -> (SrtRead, SrtWrite) {
        self.stream.into_split()
    }
}

/// One connected libsrt socket in message mode.
pub struct SrtStream {
    socket: std::sync::Arc<NativeSocket>,
}

impl SrtStream {
    /// Connect to `address` with the default profile and an empty stream id.
    ///
    /// # Errors
    ///
    /// Returns an error when the passphrase is rejected, the handshake fails,
    /// or it does not finish within 4 seconds.
    pub async fn connect(
        address: SocketAddr,
        passphrase: &str,
    ) -> io::Result<(Self, SrtSocketReport)> {
        Self::connect_with(address, passphrase, &SrtProfile::default(), "").await
    }

    /// Connect one socket after [`apply_srt_profile`].
    ///
    /// `stream_id` is empty for raw `srt`. `ws-srt` passes [`WS_SRT_STREAM_ID`].
    /// A group mode needs [`Self::connect_members`].
    ///
    /// # Errors
    ///
    /// Returns an error when the passphrase, profile, or stream id is rejected,
    /// when the handshake fails, or when it does not finish within 4 seconds.
    pub async fn connect_with(
        address: SocketAddr,
        passphrase: &str,
        profile: &SrtProfile,
        stream_id: &str,
    ) -> io::Result<(Self, SrtSocketReport)> {
        if profile.group != SrtGroupMode::Off {
            return Err(invalid("SRT group needs at least two member addresses"));
        }
        let (socket, applied) = open_caller(passphrase, profile, stream_id)?;
        socket.start_connect(address)?;
        wait_until_connected(&socket).await?;
        let report = socket.snapshot(
            profile,
            stream_id,
            applied.unsupported,
            applied.packet_filter,
            false,
        );
        Ok((
            Self {
                socket: std::sync::Arc::new(socket),
            },
            report,
        ))
    }

    /// Connect a group, or one socket when bonding is unavailable.
    ///
    /// `Prefer` falls back to `members[0]` and records [`SrtHandshakeExtension::Group`].
    /// `Require` returns the group error. Fewer than two addresses fails before connect.
    ///
    /// # Errors
    ///
    /// Returns an error when the member list, passphrase, or profile is rejected,
    /// or when `Require` cannot open a group.
    pub async fn connect_members(
        members: &[SocketAddr],
        passphrase: &str,
        profile: &SrtProfile,
        stream_id: &str,
    ) -> io::Result<(Self, SrtSocketReport)> {
        reject_group_list(profile, members)?;
        reject_passphrase(passphrase)?;
        reject_profile(profile, stream_id)?;
        match open_group(members, passphrase, profile, stream_id) {
            Ok((socket, applied)) => match wait_until_connected(&socket).await {
                Ok(()) => {
                    let report = socket.snapshot(
                        profile,
                        stream_id,
                        applied.unsupported,
                        applied.packet_filter,
                        true,
                    );
                    Ok((
                        Self {
                            socket: std::sync::Arc::new(socket),
                        },
                        report,
                    ))
                }
                Err(error) => fallback_group(members, passphrase, profile, stream_id, error).await,
            },
            Err(error) => fallback_group(members, passphrase, profile, stream_id, error).await,
        }
    }

    /// Split the stream so the reader and the writer can run apart.
    pub fn into_split(self) -> (SrtRead, SrtWrite) {
        let write = SrtWrite {
            socket: std::sync::Arc::clone(&self.socket),
            wait: None,
        };
        let read = SrtRead {
            socket: self.socket,
            wait: None,
        };
        (read, write)
    }

    fn snapshot(
        &self,
        profile: &SrtProfile,
        stream_id: &str,
        unsupported: Vec<SrtHandshakeExtension>,
        packet_filter: bool,
        group: bool,
    ) -> SrtSocketReport {
        self.socket
            .snapshot(profile, stream_id, unsupported, packet_filter, group)
    }
}

/// Read half of an [`SrtStream`]. Each successful poll is one libsrt message.
pub struct SrtRead {
    socket: std::sync::Arc<NativeSocket>,
    wait: Option<Wait>,
}

impl SrtRead {
    /// Receive one message. `Ok(None)` is end of stream.
    pub fn poll_message(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Option<Vec<u8>>>> {
        let socket = std::sync::Arc::clone(&self.socket);
        poll_ready(&mut self.wait, cx, || socket.try_recv_message())
    }
}

/// Write half of an [`SrtStream`]. One poll sends the whole buffer as one message.
pub struct SrtWrite {
    socket: std::sync::Arc<NativeSocket>,
    wait: Option<Wait>,
}

impl SrtWrite {
    /// Send `bytes` as one libsrt message.
    pub fn poll_message(&mut self, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<()>> {
        if bytes.is_empty() {
            return Poll::Ready(Ok(()));
        }
        let socket = std::sync::Arc::clone(&self.socket);
        poll_ready(&mut self.wait, cx, || socket.try_send_message(bytes))
    }
}

pub(crate) fn link_error() -> Option<String> {
    match startup() {
        Ok(()) => None,
        Err(error) => Some(error.to_string()),
    }
}

struct Applied {
    unsupported: Vec<SrtHandshakeExtension>,
    packet_filter: bool,
}

fn apply_srt_profile(
    socket: &NativeSocket,
    profile: &SrtProfile,
    stream_id: &str,
    passphrase: &str,
    listener: bool,
) -> io::Result<Applied> {
    let mut applied = Applied {
        unsupported: Vec::new(),
        packet_filter: false,
    };
    let mut set = |option, bytes: &[u8]| socket.set_raw(option, bytes);
    install_profile(profile, stream_id, listener, &mut set, &mut applied)?;
    let passphrase = passphrase_text(passphrase);
    socket.set_raw(sys::SRT_SOCKOPT_SRTO_PASSPHRASE, passphrase.as_bytes())?;
    Ok(applied)
}

fn install_profile(
    profile: &SrtProfile,
    stream_id: &str,
    listener: bool,
    set: &mut dyn FnMut(sys::SRT_SOCKOPT, &[u8]) -> io::Result<()>,
    applied: &mut Applied,
) -> io::Result<()> {
    let transtype = match profile.congestion {
        SrtCongestion::Live => sys::SRT_TRANSTYPE_SRTT_LIVE as i32,
        SrtCongestion::File => sys::SRT_TRANSTYPE_SRTT_FILE as i32,
    };
    set(sys::SRT_SOCKOPT_SRTO_TRANSTYPE, &transtype.to_ne_bytes())?;
    let congestion: &[u8] = match profile.congestion {
        SrtCongestion::Live => b"live",
        SrtCongestion::File => b"file",
    };
    set(sys::SRT_SOCKOPT_SRTO_CONGESTION, congestion)?;
    set(sys::SRT_SOCKOPT_SRTO_MESSAGEAPI, &[1])?;
    set(sys::SRT_SOCKOPT_SRTO_TLPKTDROP, &[0])?;
    if profile.congestion == SrtCongestion::Live
        && set(sys::SRT_SOCKOPT_SRTO_TSBPDMODE, &[1]).is_err()
    {
        applied.note_handshake();
    }
    set(sys::SRT_SOCKOPT_SRTO_SNDSYN, &[0])?;
    set(sys::SRT_SOCKOPT_SRTO_RCVSYN, &[0])?;
    set(
        sys::SRT_SOCKOPT_SRTO_CONNTIMEO,
        &CONN_TIMEOUT_MS.to_ne_bytes(),
    )?;
    set(
        sys::SRT_SOCKOPT_SRTO_PEERIDLETIMEO,
        &PEER_IDLE_MS.to_ne_bytes(),
    )?;
    set(
        sys::SRT_SOCKOPT_SRTO_PBKEYLEN,
        &profile.pbkeylen.to_ne_bytes(),
    )?;
    set(sys::SRT_SOCKOPT_SRTO_ENFORCEDENCRYPTION, &[1])?;
    if !stream_id.is_empty() {
        set(sys::SRT_SOCKOPT_SRTO_STREAMID, stream_id.as_bytes())?;
    }
    let latency = latency_ms(profile.latency)?.to_ne_bytes();
    set(sys::SRT_SOCKOPT_SRTO_RCVLATENCY, &latency)?;
    set(sys::SRT_SOCKOPT_SRTO_PEERLATENCY, &latency)?;
    if let Some(filter) = profile
        .packet_filter
        .as_deref()
        .filter(|filter| !filter.is_empty())
    {
        if set(sys::SRT_SOCKOPT_SRTO_PACKETFILTER, filter.as_bytes()).is_ok() {
            applied.packet_filter = true;
        } else {
            applied.note(SrtHandshakeExtension::PacketFilter);
        }
    }
    if listener
        && profile.group != SrtGroupMode::Off
        && set(sys::SRT_SOCKOPT_SRTO_GROUPCONNECT, &[1]).is_err()
    {
        applied.note(SrtHandshakeExtension::Group);
    }
    Ok(())
}

impl Applied {
    fn note(&mut self, extension: SrtHandshakeExtension) {
        if !self.unsupported.contains(&extension) {
            self.unsupported.push(extension);
        }
    }

    fn note_handshake(&mut self) {
        self.note(SrtHandshakeExtension::Handshake);
    }
}

fn open_caller(
    passphrase: &str,
    profile: &SrtProfile,
    stream_id: &str,
) -> io::Result<(NativeSocket, Applied)> {
    reject_passphrase(passphrase)?;
    reject_profile(profile, stream_id)?;
    let socket = NativeSocket::create()?;
    let applied = apply_srt_profile(&socket, profile, stream_id, passphrase, false)?;
    Ok((socket, applied))
}

fn open_group(
    members: &[SocketAddr],
    passphrase: &str,
    profile: &SrtProfile,
    stream_id: &str,
) -> io::Result<(NativeSocket, Applied)> {
    let passphrase = passphrase_text(passphrase);
    let kind = match profile.group_type {
        SrtGroupType::Broadcast => sys::SRT_GROUP_TYPE_SRT_GTYPE_BROADCAST,
        SrtGroupType::Backup => sys::SRT_GROUP_TYPE_SRT_GTYPE_BACKUP,
    };
    // SAFETY: srt_startup has finished. Drop closes this group socket.
    let handle = unsafe { sys::srt_create_group(kind) };
    if handle == sys::SRT_INVALID_SOCK {
        return Err(last_error("create_group").1);
    }
    let socket = NativeSocket {
        handle: Mutex::new(Some(handle)),
        listener_poll: None,
    };
    let applied = apply_srt_profile(&socket, profile, stream_id, passphrase, false)?;
    let config = SockoptConfig::create()?;
    let mut config_set = |option, bytes: &[u8]| config.add(option, bytes);
    let mut config_applied = Applied {
        unsupported: Vec::new(),
        packet_filter: false,
    };
    install_profile(
        profile,
        stream_id,
        false,
        &mut config_set,
        &mut config_applied,
    )?;
    config.add(sys::SRT_SOCKOPT_SRTO_PASSPHRASE, passphrase.as_bytes())?;
    let mut prepared = Vec::with_capacity(members.len());
    for address in members {
        prepared.push(prepare_member(*address, config.pointer())?);
    }
    let len = i32::try_from(prepared.len()).map_err(|_| invalid("too many SRT group members"))?;
    socket.with_handle(|handle| {
        // SAFETY: `prepared` is a writable array of `len` endpoints. `config`
        // outlives this call and is released by its Drop.
        let rc = unsafe { sys::srt_connect_group(handle, prepared.as_mut_ptr(), len) };
        if rc < 0 {
            Err(last_error("connect_group").1)
        } else {
            Ok(())
        }
    })?;
    Ok((socket, applied))
}

async fn fallback_group(
    members: &[SocketAddr],
    passphrase: &str,
    profile: &SrtProfile,
    stream_id: &str,
    error: io::Error,
) -> io::Result<(SrtStream, SrtSocketReport)> {
    if profile.group != SrtGroupMode::Prefer {
        return Err(error);
    }
    let Some(first) = members.first().copied() else {
        return Err(invalid("SRT group needs at least two member addresses"));
    };
    let mut single = profile.clone();
    single.group = SrtGroupMode::Off;
    let (stream, mut report) =
        SrtStream::connect_with(first, passphrase, &single, stream_id).await?;
    report.note(SrtHandshakeExtension::Group);
    report.group = false;
    Ok((stream, report))
}

fn prepare_member(
    address: SocketAddr,
    config: *mut sys::SRT_SOCKOPT_CONFIG,
) -> io::Result<sys::SRT_SOCKGROUPCONFIG> {
    let address = SockAddr::from(address);
    let len = address_len(&address)?;
    // SAFETY: `address` is initialized for `len` bytes. A null source lets
    // libsrt pick the local address. The returned value copies that address.
    let mut member =
        unsafe { sys::srt_prepare_endpoint(std::ptr::null(), address.as_ptr().cast(), len) };
    member.config = config;
    Ok(member)
}

struct SockoptConfig(*mut sys::SRT_SOCKOPT_CONFIG);

impl SockoptConfig {
    fn create() -> io::Result<Self> {
        // SAFETY: srt_startup has finished. Drop calls srt_delete_config.
        let config = unsafe { sys::srt_create_config() };
        if config.is_null() {
            Err(last_error("create_config").1)
        } else {
            Ok(Self(config))
        }
    }

    fn pointer(&self) -> *mut sys::SRT_SOCKOPT_CONFIG {
        self.0
    }

    fn add(&self, option: sys::SRT_SOCKOPT, bytes: &[u8]) -> io::Result<()> {
        let width =
            i32::try_from(bytes.len()).map_err(|_| invalid("SRT option value is too long"))?;
        // SAFETY: `bytes` stays valid for the call. The config pointer is owned here.
        let rc = unsafe { sys::srt_config_add(self.0, option, bytes.as_ptr().cast(), width) };
        if rc < 0 {
            Err(last_error("config_add").1)
        } else {
            Ok(())
        }
    }
}

impl Drop for SockoptConfig {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: this pointer came from srt_create_config and no call still uses it.
            unsafe { sys::srt_delete_config(self.0) };
            self.0 = std::ptr::null_mut();
        }
    }
}

fn poll_ready<T>(
    wait: &mut Option<Wait>,
    cx: &mut Context<'_>,
    mut op: impl FnMut() -> io::Result<T>,
) -> Poll<io::Result<T>> {
    loop {
        match op() {
            Ok(value) => {
                *wait = None;
                return Poll::Ready(Ok(value));
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                if wait.is_none() {
                    *wait = Some(Box::pin(tokio::time::sleep(POLL_WAIT)));
                }
                let Some(sleep) = wait.as_mut() else {
                    return Poll::Pending;
                };
                if sleep.as_mut().poll(cx).is_pending() {
                    return Poll::Pending;
                }
                *wait = None;
            }
            Err(error) => {
                *wait = None;
                return Poll::Ready(Err(error));
            }
        }
    }
}

struct NativeSocket {
    handle: Mutex<Option<sys::SRTSOCKET>>,
    listener_poll: Option<i32>,
}

impl NativeSocket {
    fn create() -> io::Result<Self> {
        startup()?;
        // SAFETY: srt_startup has finished. The handle moves into this mutex
        // and is closed from Drop, which takes the same mutex.
        let handle = unsafe { sys::srt_create_socket() };
        if handle == sys::SRT_INVALID_SOCK {
            return Err(last_error("create").1);
        }
        Ok(Self {
            handle: Mutex::new(Some(handle)),
            listener_poll: None,
        })
    }

    fn bind_and_listen(&mut self, address: SocketAddr) -> io::Result<()> {
        // SAFETY: srt_startup has finished. Drop releases this epoll id once.
        let poll = unsafe { sys::srt_epoll_create() };
        if poll < 0 {
            return Err(last_error("epoll_create").1);
        }
        self.listener_poll = Some(poll);
        let address = SockAddr::from(address);
        self.with_handle(|handle| {
            let len = address_len(&address)?;
            // SAFETY: `address` is an initialized sockaddr of `len` bytes.
            // The handle stays in the mutex for the duration of the call.
            let rc = unsafe { sys::srt_bind(handle, address.as_ptr().cast(), len) };
            if rc < 0 {
                Err(last_error("bind").1)
            } else {
                Ok(())
            }
        })?;
        self.with_handle(|handle| {
            let events =
                (sys::SRT_EPOLL_OPT_SRT_EPOLL_IN | sys::SRT_EPOLL_OPT_SRT_EPOLL_ERR) as i32;
            // SAFETY: `poll` is the epoll id just created. `events` lives for
            // the call. The socket is subscribed before listen, so a finished
            // handshake cannot arrive before the subscription.
            let rc = unsafe { sys::srt_epoll_add_usock(poll, handle, &events) };
            if rc < 0 {
                return Err(last_error("epoll_add_usock").1);
            }
            // SAFETY: the socket is bound, and the handle is guarded against close.
            let rc = unsafe { sys::srt_listen(handle, LISTEN_BACKLOG) };
            if rc < 0 {
                Err(last_error("listen").1)
            } else {
                Ok(())
            }
        })
    }

    fn start_connect(&self, address: SocketAddr) -> io::Result<()> {
        let address = SockAddr::from(address);
        self.with_handle(|handle| {
            let len = address_len(&address)?;
            // SAFETY: `address` is initialized for `len` bytes. The socket is
            // nonblocking, so a handshake still in progress is not a failure.
            let rc = unsafe { sys::srt_connect(handle, address.as_ptr().cast(), len) };
            if rc >= 0 {
                return Ok(());
            }
            let (code, error) = last_error("connect");
            if in_progress(code) {
                Ok(())
            } else {
                Err(error)
            }
        })
    }

    fn try_accept(&self) -> io::Result<Option<SrtStream>> {
        let poll = self
            .listener_poll
            .ok_or_else(|| io::Error::other("SRT socket is not a listener"))?;
        let mut event = sys::SRT_EPOLL_EVENT::default();
        // SAFETY: one writable event slot. A zero timeout never blocks the
        // runtime. `poll` is owned by this listener.
        let ready = unsafe { sys::srt_epoll_uwait(poll, &mut event, 1, 0) };
        if ready == 0 {
            return Ok(None);
        }
        if ready < 0 {
            return Err(last_error("epoll_uwait").1);
        }
        let accepted = self.with_handle(|handle| {
            // SAFETY: null address outputs are allowed. The listener is
            // nonblocking, and the handle is guarded against close.
            let accepted =
                unsafe { sys::srt_accept(handle, std::ptr::null_mut(), std::ptr::null_mut()) };
            if accepted != sys::SRT_INVALID_SOCK {
                return Ok(Some(accepted));
            }
            let (code, error) = last_error("accept");
            if in_progress(code) {
                return Ok(None);
            }
            // A peer that closes before accept is removed from the queue and
            // reported as `SRT_ESCLOSED`. The listener stays `SRTS_LISTENING`.
            // That is not a listener failure: the next handshake must still
            // be accepted.
            // SAFETY: `handle` is the listener socket `with_handle` holds for
            // this call, so close cannot race the state read.
            let state = unsafe { sys::srt_getsockstate(handle) };
            if connection_closed(code) && state == sys::SRT_SOCKSTATUS_SRTS_LISTENING {
                Ok(None)
            } else {
                Err(error)
            }
        })?;
        accepted.map(accepted_stream).transpose()
    }

    fn try_recv_message(&self) -> io::Result<Option<Vec<u8>>> {
        match self.recv_capped(FIRST_MESSAGE)? {
            Recv::Message(bytes) => Ok(Some(bytes)),
            Recv::Eof => Ok(None),
            Recv::TooSmall => match self.recv_capped(MAX_MESSAGE_BYTES)? {
                Recv::Message(bytes) => Ok(Some(bytes)),
                Recv::Eof => Ok(None),
                Recv::TooSmall => Err(invalid("SRT message exceeds MAX_MESSAGE_BYTES")),
            },
        }
    }

    fn recv_capped(&self, cap: usize) -> io::Result<Recv> {
        let mut buf = vec![0_u8; cap];
        self.with_handle(|handle| {
            let len = i32::try_from(buf.len()).unwrap_or(i32::MAX);
            // SAFETY: `buf` is writable for `len` bytes. The handle is guarded
            // against close. One call returns one message, or `SRT_ELARGEMSG`
            // when the message does not fit.
            let n = unsafe { sys::srt_recvmsg(handle, buf.as_mut_ptr().cast(), len) };
            if n > 0 {
                let n = recv_count(n, buf.len())?;
                buf.truncate(n);
                return Ok(Recv::Message(buf));
            }
            if n == 0 {
                return match recv_zero(handle)? {
                    0 => Ok(Recv::Eof),
                    _ => Err(would_block("recvmsg")),
                };
            }
            let (code, error) = last_error("recvmsg");
            if code == sys::SRT_ERRNO_SRT_ELARGEMSG {
                Ok(Recv::TooSmall)
            } else if in_progress(code) {
                Err(would_block("recvmsg"))
            } else if connection_closed(code) {
                Ok(Recv::Eof)
            } else {
                Err(error)
            }
        })
    }

    fn try_send_message(&self, bytes: &[u8]) -> io::Result<()> {
        if bytes.len() > MAX_MESSAGE_BYTES {
            return Err(invalid("SRT message exceeds MAX_MESSAGE_BYTES"));
        }
        self.with_handle(|handle| {
            let len = i32::try_from(bytes.len()).map_err(|_| invalid("SRT message exceeds i32"))?;
            // SAFETY: `bytes` is initialized for `len` bytes. The handle is
            // guarded against close. Message mode sends this buffer as one message.
            let n = unsafe {
                sys::srt_sendmsg(handle, bytes.as_ptr().cast(), len, sys::SRT_MSGTTL_INF, 1)
            };
            if n == len {
                return Ok(());
            }
            if n > 0 {
                return Err(io::Error::other("libsrt sent a partial message"));
            }
            let (code, error) = last_error("sendmsg");
            if n == 0 || in_progress(code) {
                Err(would_block("sendmsg"))
            } else {
                Err(error)
            }
        })
    }

    fn snapshot(
        &self,
        profile: &SrtProfile,
        stream_id: &str,
        unsupported: Vec<SrtHandshakeExtension>,
        packet_filter: bool,
        group: bool,
    ) -> SrtSocketReport {
        let fallback_ms = u32::try_from(profile.latency.as_millis()).unwrap_or(120);
        let latency_ms = match self.get_int(sys::SRT_SOCKOPT_SRTO_RCVLATENCY) {
            Ok(value) if value >= 0 => u32::try_from(value).unwrap_or(fallback_ms),
            _ => fallback_ms,
        };
        let congestion = match self.get_string(sys::SRT_SOCKOPT_SRTO_CONGESTION) {
            Ok(name) if name.eq_ignore_ascii_case("file") => SrtCongestion::File,
            Ok(name) if name.eq_ignore_ascii_case("live") => SrtCongestion::Live,
            _ => profile.congestion,
        };
        let encrypted = self
            .get_bool(sys::SRT_SOCKOPT_SRTO_ENFORCEDENCRYPTION)
            .unwrap_or(true);
        let tlpktdrop = self
            .get_bool(sys::SRT_SOCKOPT_SRTO_TLPKTDROP)
            .unwrap_or(false);
        let stream_id = self
            .get_string(sys::SRT_SOCKOPT_SRTO_STREAMID)
            .unwrap_or_else(|_| stream_id.to_owned());
        let peer_version = match self.get_int(sys::SRT_SOCKOPT_SRTO_PEERVERSION) {
            Ok(value) if value >= 0 => u32::try_from(value).ok(),
            _ => None,
        };
        SrtSocketReport {
            peer_version,
            latency_ms,
            congestion,
            encrypted,
            stream_id,
            packet_filter,
            group,
            tlpktdrop,
            unsupported,
        }
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.with_handle(|handle| {
            // SAFETY: `try_init` supplies zeroed storage and its capacity.
            // libsrt writes a sockaddr and updates the length. The handle is
            // guarded against close.
            let (_, address) = unsafe {
                SockAddr::try_init(|storage, length| {
                    if sys::srt_getsockname(handle, storage.cast(), length.cast()) < 0 {
                        Err(last_error("getsockname").1)
                    } else {
                        Ok(())
                    }
                })
            }?;
            address
                .as_socket()
                .ok_or_else(|| io::Error::other("libsrt returned a non-IP address"))
        })
    }

    fn sock_state(&self) -> io::Result<sys::SRT_SOCKSTATUS> {
        self.with_handle(|handle| {
            // SAFETY: the handle is owned and guarded against close.
            Ok(unsafe { sys::srt_getsockstate(handle) })
        })
    }

    fn set_int(&self, option: sys::SRT_SOCKOPT, value: i32) -> io::Result<()> {
        self.set_raw(option, &value.to_ne_bytes())
    }

    fn set_raw(&self, option: sys::SRT_SOCKOPT, bytes: &[u8]) -> io::Result<()> {
        self.with_handle(|handle| {
            let width =
                i32::try_from(bytes.len()).map_err(|_| invalid("SRT option value is too long"))?;
            // SAFETY: `bytes` stays valid for the call. libsrt copies `width` bytes.
            let rc = unsafe { sys::srt_setsockflag(handle, option, bytes.as_ptr().cast(), width) };
            if rc < 0 {
                Err(last_error("setsockflag").1)
            } else {
                Ok(())
            }
        })
    }

    fn get_int(&self, option: sys::SRT_SOCKOPT) -> io::Result<i32> {
        self.with_handle(|handle| {
            let mut value = 0_i32;
            let mut width = INT_WIDTH;
            // SAFETY: `value` is four writable bytes. `width` is in-out.
            // The handle is guarded against close.
            let rc = unsafe {
                sys::srt_getsockflag(handle, option, (&raw mut value).cast(), &raw mut width)
            };
            if rc < 0 {
                Err(last_error("getsockflag").1)
            } else {
                Ok(value)
            }
        })
    }

    fn get_bool(&self, option: sys::SRT_SOCKOPT) -> io::Result<bool> {
        self.with_handle(|handle| {
            let mut value = [0_u8; 4];
            let mut width = INT_WIDTH;
            // SAFETY: `value` is writable for `width` bytes. libsrt writes the
            // option and updates `width`. The handle is guarded against close.
            let rc = unsafe {
                sys::srt_getsockflag(handle, option, value.as_mut_ptr().cast(), &raw mut width)
            };
            if rc < 0 {
                Err(last_error("getsockflag").1)
            } else {
                let n = usize::try_from(width).unwrap_or(0).min(value.len());
                Ok(value[..n].iter().any(|byte| *byte != 0))
            }
        })
    }

    fn get_string(&self, option: sys::SRT_SOCKOPT) -> io::Result<String> {
        self.with_handle(|handle| {
            let mut buf = vec![0_u8; 512];
            let mut width = i32::try_from(buf.len()).unwrap_or(512);
            // SAFETY: `buf` is writable for `width` bytes. libsrt writes the
            // string and updates `width`. The handle is guarded against close.
            let rc = unsafe {
                sys::srt_getsockflag(handle, option, buf.as_mut_ptr().cast(), &raw mut width)
            };
            if rc < 0 {
                return Err(last_error("getsockflag").1);
            }
            let n = usize::try_from(width.max(0)).unwrap_or(0).min(buf.len());
            let end = buf[..n].iter().position(|byte| *byte == 0).unwrap_or(n);
            Ok(String::from_utf8_lossy(&buf[..end]).into_owned())
        })
    }

    fn with_handle<T>(&self, call: impl FnOnce(sys::SRTSOCKET) -> io::Result<T>) -> io::Result<T> {
        let guard = self
            .handle
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let handle = guard
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "SRT socket closed"))?;
        call(handle)
    }
}

impl Drop for NativeSocket {
    fn drop(&mut self) {
        let handle = self
            .handle
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take();
        if let Some(handle) = handle {
            // SAFETY: the handle was taken out of the mutex, and Drop runs
            // only after every `Arc` clone is gone, so no syscall still uses it.
            unsafe {
                sys::srt_close(handle);
            }
        }
        if let Some(poll) = self.listener_poll.take() {
            // SAFETY: this epoll id is owned here, and accept has stopped
            // before the listener is dropped.
            unsafe {
                sys::srt_epoll_release(poll);
            }
        }
    }
}

enum Recv {
    Message(Vec<u8>),
    Eof,
    TooSmall,
}

fn accepted_stream(handle: sys::SRTSOCKET) -> io::Result<SrtStream> {
    let socket = NativeSocket {
        handle: Mutex::new(Some(handle)),
        listener_poll: None,
    };
    socket.set_raw(sys::SRT_SOCKOPT_SRTO_RCVSYN, &[0])?;
    socket.set_raw(sys::SRT_SOCKOPT_SRTO_SNDSYN, &[0])?;
    Ok(SrtStream {
        socket: std::sync::Arc::new(socket),
    })
}

async fn wait_until_connected(socket: &NativeSocket) -> io::Result<()> {
    let wait = async {
        loop {
            match socket.sock_state()? {
                sys::SRT_SOCKSTATUS_SRTS_CONNECTED => return Ok(()),
                sys::SRT_SOCKSTATUS_SRTS_CONNECTING | sys::SRT_SOCKSTATUS_SRTS_OPENED => {}
                state => {
                    return Err(io::Error::new(
                        io::ErrorKind::ConnectionRefused,
                        format!("libsrt handshake failed (socket state {state})"),
                    ));
                }
            }
            tokio::time::sleep(POLL_WAIT).await;
        }
    };
    match tokio::time::timeout(CONNECT_TIMEOUT, wait).await {
        Ok(result) => result,
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "libsrt handshake timed out",
        )),
    }
}

fn startup() -> io::Result<()> {
    static STARTUP: OnceLock<Result<(), String>> = OnceLock::new();
    match STARTUP.get_or_init(|| {
        // SAFETY: process-wide init runs once. There is no srt_cleanup while
        // a socket from this process may still be open.
        if unsafe { sys::srt_startup() } == 0 {
            Ok(())
        } else {
            Err(last_error("startup").1.to_string())
        }
    }) {
        Ok(()) => Ok(()),
        Err(error) => Err(io::Error::other(error.clone())),
    }
}

/// A Windows text read leaves CR, LF, or one pair of quotes around the same secret.
/// Those bytes are not a second secret. libsrt would keep them and finish in `SRTS_BROKEN`.
fn passphrase_text(passphrase: &str) -> &str {
    let text = passphrase.trim_end_matches(['\r', '\n']);
    let bytes = text.as_bytes();
    if bytes.len() >= 2
        && ((bytes[0] == b'"' && bytes[bytes.len() - 1] == b'"')
            || (bytes[0] == b'\'' && bytes[bytes.len() - 1] == b'\''))
    {
        text[1..text.len() - 1].trim_end_matches(['\r', '\n'])
    } else {
        text
    }
}

fn reject_passphrase(passphrase: &str) -> io::Result<()> {
    let passphrase = passphrase_text(passphrase);
    if (10..=79).contains(&passphrase.len()) && !passphrase.as_bytes().contains(&0) {
        Ok(())
    } else {
        Err(invalid(
            "SRT passphrase must be 10 to 79 bytes and contain no NUL",
        ))
    }
}

fn reject_profile(profile: &SrtProfile, stream_id: &str) -> io::Result<()> {
    if !matches!(profile.pbkeylen, 16 | 24 | 32) {
        return Err(invalid("SRTO_PBKEYLEN must be 16, 24, or 32"));
    }
    reject_stream_id(stream_id)?;
    latency_ms(profile.latency)?;
    Ok(())
}

fn reject_stream_id(id: &str) -> io::Result<()> {
    if id.len() > 512 || id.as_bytes().contains(&0) {
        Err(invalid(
            "SRT stream id must be at most 512 bytes and contain no NUL",
        ))
    } else {
        Ok(())
    }
}

fn reject_group_list(profile: &SrtProfile, members: &[SocketAddr]) -> io::Result<()> {
    if profile.group == SrtGroupMode::Off {
        return Err(invalid("SRT group mode is off"));
    }
    if members.len() < 2 {
        return Err(invalid("SRT group needs at least two member addresses"));
    }
    Ok(())
}

fn latency_ms(latency: Duration) -> io::Result<i32> {
    i32::try_from(latency.as_millis())
        .map_err(|_| invalid("SRT latency does not fit i32 milliseconds"))
}

fn address_len(address: &SockAddr) -> io::Result<i32> {
    i32::try_from(address.len()).map_err(|_| invalid("socket address length does not fit i32"))
}

fn recv_count(n: i32, cap: usize) -> io::Result<usize> {
    let n = usize::try_from(n).map_err(|_| io::Error::other("libsrt returned a negative size"))?;
    if n > cap {
        Err(io::Error::other(
            "libsrt reported more bytes than the buffer",
        ))
    } else {
        Ok(n)
    }
}

fn recv_zero(handle: sys::SRTSOCKET) -> io::Result<usize> {
    // SAFETY: caller holds the socket mutex, so close cannot race this read.
    let state = unsafe { sys::srt_getsockstate(handle) };
    if state == sys::SRT_SOCKSTATUS_SRTS_CONNECTED || state == sys::SRT_SOCKSTATUS_SRTS_CONNECTING {
        Err(would_block("recvmsg"))
    } else {
        Ok(0)
    }
}

fn last_error(operation: &str) -> (i32, io::Error) {
    // SAFETY: a null errno output is allowed. The description pointer is
    // thread-local and is copied before the next libsrt call on this thread.
    let code = unsafe { sys::srt_getlasterror(std::ptr::null_mut()) };
    let detail = unsafe { CStr::from_ptr(sys::srt_getlasterror_str()) }.to_string_lossy();
    (
        code,
        io::Error::other(format!("libsrt {operation}: {detail}")),
    )
}

fn in_progress(code: i32) -> bool {
    code == sys::SRT_ERRNO_SRT_EASYNCRCV || code == sys::SRT_ERRNO_SRT_EASYNCSND
}

fn connection_closed(code: i32) -> bool {
    code == sys::SRT_ERRNO_SRT_ECONNLOST
        || code == sys::SRT_ERRNO_SRT_ESCLOSED
        || code == sys::SRT_ERRNO_SRT_ECONNFAIL
        || code == sys::SRT_ERRNO_SRT_ENOCONN
}

fn would_block(operation: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::WouldBlock,
        format!("libsrt {operation} would block"),
    )
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trailing_line_ending_is_not_part_of_the_passphrase() {
        assert_eq!(passphrase_text("0123456789\r"), "0123456789");
        assert_eq!(passphrase_text("0123456789\n"), "0123456789");
        assert_eq!(passphrase_text("0123456789\r\n"), "0123456789");
        assert_eq!(passphrase_text("\"0123456789\"\r"), "0123456789");
        assert_eq!(passphrase_text("'0123456789'\n"), "0123456789");
        assert_eq!(passphrase_text("0123456789"), "0123456789");
        assert_ne!(passphrase_text("0123456789ZZ"), "0123456789");
        assert!(reject_passphrase("012345678\r").is_err());
        assert!(reject_passphrase("0123456789\r").is_ok());
        assert!(reject_passphrase(&"p".repeat(80)).is_err());
        let mut ended = "p".repeat(79);
        ended.push('\r');
        assert!(reject_passphrase(&ended).is_ok());
    }

    #[test]
    fn passphrase_outside_10_to_79_does_not_open_a_socket() {
        let address = "127.0.0.1:0".parse().expect("address");
        assert!(SrtListener::bind(address, "short").is_err());
        let long = "p".repeat(80);
        assert!(SrtListener::bind(address, &long).is_err());
    }

    #[test]
    fn pbkeylen_other_than_16_24_32_fails_before_connect() {
        let address = "127.0.0.1:0".parse().expect("address");
        let profile = SrtProfile {
            pbkeylen: 15,
            ..SrtProfile::default()
        };
        assert!(SrtListener::bind_with(address, "json-rpc-srt-test", &profile).is_err());
    }

    #[test]
    fn stream_id_selects_the_application_frame() {
        assert_eq!(
            SrtApplication::from_stream_id(""),
            Some(SrtApplication::Raw)
        );
        assert_eq!(
            SrtApplication::from_stream_id(RAW_SRT_STREAM_ID),
            Some(SrtApplication::Raw)
        );
        assert_eq!(
            SrtApplication::from_stream_id(WS_SRT_STREAM_ID),
            Some(SrtApplication::WebSocket)
        );
        assert_eq!(SrtApplication::from_stream_id("other"), None);
    }
}
