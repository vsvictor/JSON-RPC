//! Userspace SCTP for the catalog name `sctp` when the kernel refuses it,
//! and on the same port when the kernel socket stays bound.
//!
//! [`crate::sctp`] stays the kernel association. The catalog starts this module
//! when [`udp_path_allowed`] is true, when `IPPROTO_SCTP` `bind` fails, when
//! [`sctp_bind_rejected`] is set, or beside a bound kernel socket.
//! `ws-sctp` uses the same association. Its user record
//! has no local length and starts with `WSU2`. Each peer keeps its own
//! association. An INIT from another peer does not drop an open one. The UDP body is
//! one RFC 9260 packet (common header, CRC32c, chunks) as RFC 6951 describes,
//! and the SCTP ports are the UDP ports. Stream 0 and PPID 0 carry one user
//! record. The DATA flags byte keeps B and E and sets the RFC 7053 I bit.
//! U stays clear. The 4-byte length on [`UdpSctpRead`] stays local for `sctp`.
//! [`UdpSctpRead::bare`] omits it.
//! [`UdpSctpStream::connect_ip`] is the same association on `IPPROTO_SCTP`.
//! The catalog does not call it.

use std::{
    io,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use json_rpc_transport::CancellationToken;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::UdpSocket,
    sync::mpsc,
    task::JoinHandle,
};

const NOT_ESTABLISHED: &str = "SCTP association was not established";
const ATTEMPTS: u8 = 4;
const RETRANSMIT: Duration = Duration::from_millis(200);
const A_RWND: u32 = 1_048_576;
const MAX_UDP_USER: usize = 60_000;
const COOKIE_MAGIC: &[u8] = b"JRPC";

const CHUNK_DATA: u8 = 0;
const CHUNK_INIT: u8 = 1;
const CHUNK_INIT_ACK: u8 = 2;
const CHUNK_SACK: u8 = 3;
const CHUNK_HEARTBEAT: u8 = 4;
const CHUNK_HEARTBEAT_ACK: u8 = 5;
const CHUNK_ABORT: u8 = 6;
const CHUNK_SHUTDOWN: u8 = 7;
const CHUNK_SHUTDOWN_ACK: u8 = 8;
const CHUNK_COOKIE_ECHO: u8 = 10;
const CHUNK_COOKIE_ACK: u8 = 11;
const CHUNK_SHUTDOWN_COMPLETE: u8 = 14;

const PARAM_HEARTBEAT: u16 = 1;
const PARAM_COOKIE: u16 = 7;
const DATA_BEGIN_END: u8 = 0x03;
/// RFC 7053 I bit. Mask in the DATA flags byte.
const DATA_SACK_IMMEDIATELY: u8 = 0x08;

/// One ordered user record: B and E set, U clear. The I bit may be either value.
fn data_is_one_record(flags: u8) -> bool {
    flags & !DATA_SACK_IMMEDIATELY == DATA_BEGIN_END
}

/// `true` when the kernel rejected `IPPROTO_SCTP`.
///
/// The catalog name `sctp` uses this module only then. A direct call from a
/// test still builds the UDP association on a host whose kernel accepts the
/// socket. That call does not replace the kernel path.
pub fn udp_path_allowed() -> bool {
    crate::sctp_unavailable().is_some()
}

/// Witness seam. Presence of `JSON_RPC_SCTP_BIND_REJECT` forces catalog `sctp`
/// onto this module. Unset, a successful kernel bind stays on the kernel socket.
/// This is not [`crate::sctp_unavailable`] and not the `IPPROTO_SCTP` client seam.
pub fn sctp_bind_rejected() -> bool {
    std::env::var_os("JSON_RPC_SCTP_BIND_REJECT").is_some()
}

/// One packet in, one packet out. UDP and `IPPROTO_SCTP` both use it.
pub(crate) trait PacketPipe: Send + Sync {
    fn push<'a>(
        &'a self,
        bytes: &'a [u8],
        dest: Option<SocketAddr>,
    ) -> impl std::future::Future<Output = io::Result<()>> + Send + 'a;

    fn pull<'a>(
        &'a self,
        buf: &'a mut [u8],
        dest: Option<SocketAddr>,
    ) -> impl std::future::Future<Output = io::Result<Option<usize>>> + Send + 'a;
}

impl PacketPipe for UdpSocket {
    async fn push(&self, bytes: &[u8], dest: Option<SocketAddr>) -> io::Result<()> {
        let n = if let Some(dest) = dest {
            self.send_to(bytes, dest).await?
        } else {
            self.send(bytes).await?
        };
        if n != bytes.len() {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "short SCTP datagram",
            ));
        }
        Ok(())
    }

    async fn pull(&self, buf: &mut [u8], dest: Option<SocketAddr>) -> io::Result<Option<usize>> {
        if let Some(peer) = dest {
            let (n, from) = match self.recv_from(buf).await {
                Ok(pair) => pair,
                Err(error) if ignored_udp(&error) => return Ok(None),
                Err(error) => return Err(error),
            };
            if from != peer {
                return Ok(None);
            }
            Ok(Some(n))
        } else {
            match self.recv(buf).await {
                Ok(n) => Ok(Some(n)),
                Err(error) if ignored_udp(&error) => Ok(None),
                Err(error) => Err(error),
            }
        }
    }
}

/// Listener for userspace associations on one UDP socket.
pub struct UdpSctpListener {
    local: SocketAddr,
    accept_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<UdpSctpStream>>,
    stop: CancellationToken,
    task: Option<JoinHandle<()>>,
}

impl UdpSctpListener {
    /// Bind a UDP socket and accept each peer on its own association.
    ///
    /// An INIT from another address leaves an open association in place.
    ///
    /// # Errors
    ///
    /// [`io::Error`] when the UDP socket does not bind.
    pub async fn bind(addr: SocketAddr) -> io::Result<Self> {
        let socket = UdpSocket::bind(addr).await?;
        let local = socket.local_addr()?;
        let (accept_tx, accept_rx) = mpsc::unbounded_channel();
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let stop = CancellationToken::new();
        let task_stop = stop.clone();
        let task = tokio::spawn(async move {
            server_loop(socket, accept_tx, cmd_tx, cmd_rx, task_stop).await;
        });
        Ok(Self {
            local,
            accept_rx: tokio::sync::Mutex::new(accept_rx),
            stop,
            task: Some(task),
        })
    }

    /// Address the UDP socket is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    /// Next established association.
    ///
    /// # Errors
    ///
    /// [`io::Error`] when the listener stops.
    pub async fn accept(&self) -> io::Result<UdpSctpStream> {
        let mut rx = self.accept_rx.lock().await;
        tokio::select! {
            biased;
            _ = self.stop.cancelled() => Err(stopped()),
            next = rx.recv() => next.ok_or_else(stopped),
        }
    }
}

impl Drop for UdpSctpListener {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

/// One established userspace association.
pub struct UdpSctpStream {
    read: UdpSctpRead,
    write: UdpSctpWrite,
}

impl UdpSctpStream {
    /// Handshake with `addr` and return the association.
    ///
    /// The handshake exchanges INIT, INIT-ACK, COOKIE-ECHO, COOKIE-ACK,
    /// HEARTBEAT, and HEARTBEAT-ACK. A missing reply becomes
    /// `SCTP association was not established` after four attempts.
    ///
    /// # Errors
    ///
    /// [`io::Error`] when the UDP socket fails or the peer does not finish.
    pub async fn connect(addr: SocketAddr) -> io::Result<Self> {
        let socket = UdpSocket::bind(unspecified(addr)).await?;
        socket.connect(addr).await?;
        let local_port = socket.local_addr()?.port();
        let keys = handshake_client(&socket, local_port, addr.port(), true).await?;
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (inbound_tx, inbound_rx) = mpsc::unbounded_channel();
        let live = Live::open(1, keys, None, inbound_tx);
        let hold = cmd_tx.clone();
        tokio::spawn(async move {
            let _hold = hold;
            drive_client(socket, live, cmd_rx).await;
        });
        Ok(Self::from_ends(inbound_rx, cmd_tx, 1))
    }

    /// Handshake with a kernel listener on `IPPROTO_SCTP`.
    ///
    /// The State Cookie from INIT-ACK is copied into COOKIE-ECHO. This is
    /// not the catalog path. `ws-sctp` does not call it. A host without this
    /// socket returns `SCTP IPPROTO_SCTP crate path is not open`.
    ///
    /// # Errors
    ///
    /// [`io::Error`] when the raw socket is refused or the association does
    /// not finish.
    pub async fn connect_ip(addr: SocketAddr) -> io::Result<Self> {
        #[cfg(not(target_os = "linux"))]
        {
            let _ = addr;
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "SCTP IPPROTO_SCTP crate path is not open",
            ));
        }
        #[cfg(target_os = "linux")]
        {
            let pipe = crate::sctp_ip::KernelPipe::open(addr).await?;
            let local_port = pipe.local_port();
            let keys = handshake_client(&pipe, local_port, addr.port(), false).await?;
            let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
            let (inbound_tx, inbound_rx) = mpsc::unbounded_channel();
            let live = Live::open(1, keys, None, inbound_tx);
            let hold = cmd_tx.clone();
            tokio::spawn(async move {
                let _hold = hold;
                drive_client(pipe, live, cmd_rx).await;
            });
            Ok(Self::from_ends(inbound_rx, cmd_tx, 1))
        }
    }

    /// Split the association into the local reader and the record writer.
    pub fn into_split(self) -> (UdpSctpRead, UdpSctpWrite) {
        (self.read, self.write)
    }

    fn from_ends(
        inbound: mpsc::UnboundedReceiver<Vec<u8>>,
        cmd_tx: mpsc::UnboundedSender<Cmd>,
        id: u64,
    ) -> Self {
        Self {
            read: UdpSctpRead {
                inbound,
                pending: Vec::new(),
                pos: 0,
                bare: false,
            },
            write: UdpSctpWrite {
                tx: Some(cmd_tx),
                id,
            },
        }
    }
}

/// Reads one user record. `sctp` keeps a local 4-byte length. [`Self::bare`]
/// drops that length so a `ws-sctp` record can start with `WSU2`.
pub struct UdpSctpRead {
    inbound: mpsc::UnboundedReceiver<Vec<u8>>,
    pending: Vec<u8>,
    pos: usize,
    bare: bool,
}

impl UdpSctpRead {
    /// The user record without the local length.
    pub fn bare(mut self) -> Self {
        self.bare = true;
        self
    }
}

impl AsyncRead for UdpSctpRead {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if this.pos >= this.pending.len() {
            match this.inbound.poll_recv(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => return Poll::Ready(Ok(())),
                Poll::Ready(Some(record)) => {
                    this.pending.clear();
                    this.pos = 0;
                    if !this.bare {
                        let len = u32::try_from(record.len()).unwrap_or(u32::MAX);
                        this.pending.extend_from_slice(&len.to_be_bytes());
                    }
                    this.pending.extend_from_slice(&record);
                }
            }
        }
        let rest = &this.pending[this.pos..];
        let n = rest.len().min(buf.remaining());
        buf.put_slice(&rest[..n]);
        this.pos += n;
        Poll::Ready(Ok(()))
    }
}

/// One `poll_write` buffer is one user record.
pub struct UdpSctpWrite {
    tx: Option<mpsc::UnboundedSender<Cmd>>,
    id: u64,
}

impl AsyncWrite for UdpSctpWrite {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        if buf.len() > MAX_UDP_USER {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "SCTP record exceeds one UDP datagram",
            )));
        }
        let this = self.get_mut();
        let Some(tx) = this.tx.as_ref() else {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "SCTP association closed",
            )));
        };
        tx.send(Cmd::Record {
            id: this.id,
            bytes: buf.to_vec(),
        })
        .map_err(|_| {
            io::Error::new(io::ErrorKind::BrokenPipe, "SCTP association closed")
        })?;
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Some(tx) = this.tx.take() {
            let _ = tx.send(Cmd::Closed { id: this.id });
        }
        Poll::Ready(Ok(()))
    }
}

impl Drop for UdpSctpWrite {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Cmd::Closed { id: self.id });
        }
    }
}

enum Cmd {
    Record { id: u64, bytes: Vec<u8> },
    Closed { id: u64 },
}

#[derive(Clone, Copy)]
struct Keys {
    local_tag: u32,
    peer_tag: u32,
    local_tsn: u32,
    peer_tsn: u32,
    local_port: u16,
    peer_port: u16,
}

struct Pending {
    tsn: u32,
    packet: Vec<u8>,
    tries: u8,
}

enum Phase {
    Open,
    ShutSent,
    ShutRecv,
}

struct Live {
    id: u64,
    keys: Keys,
    dest: Option<SocketAddr>,
    inbound: Option<mpsc::UnboundedSender<Vec<u8>>>,
    next_tsn: u32,
    expect_tsn: u32,
    next_ssn: u16,
    unacked: Vec<Pending>,
    closing: Option<Vec<u8>>,
    close_tries: u8,
    phase: Phase,
}

impl Live {
    fn open(
        id: u64,
        keys: Keys,
        dest: Option<SocketAddr>,
        inbound: mpsc::UnboundedSender<Vec<u8>>,
    ) -> Self {
        let next_tsn = keys.local_tsn;
        let expect_tsn = keys.peer_tsn;
        Self {
            id,
            keys,
            dest,
            inbound: Some(inbound),
            next_tsn,
            expect_tsn,
            next_ssn: 0,
            unacked: Vec::new(),
            closing: None,
            close_tries: 0,
            phase: Phase::Open,
        }
    }

    fn eof_reader(&mut self) {
        self.inbound.take();
    }
}

enum Step {
    Stop,
    Idle,
    Tick,
    Cmd(Cmd),
    Datagram { from: SocketAddr, bytes: Vec<u8> },
}

enum Shake {
    Cookie,
    Heartbeat,
}

struct PendingHs {
    peer: SocketAddr,
    keys: Keys,
    cookie: Vec<u8>,
    phase: Shake,
    outbound: Vec<u8>,
    tries: u8,
    deadline: tokio::time::Instant,
}

enum ShakeStep {
    Wait,
    Send(Vec<u8>),
    Ready { keys: Keys, ack: Vec<u8> },
}

async fn server_loop(
    socket: UdpSocket,
    accept_tx: mpsc::UnboundedSender<UdpSctpStream>,
    cmd_tx: mpsc::UnboundedSender<Cmd>,
    mut cmd_rx: mpsc::UnboundedReceiver<Cmd>,
    stop: CancellationToken,
) {
    let _hold = cmd_tx.clone();
    let Ok(local) = socket.local_addr() else {
        return;
    };
    let local_port = local.port();
    let mut lives: Vec<Live> = Vec::new();
    let mut pending: Vec<PendingHs> = Vec::new();
    let mut next_id = 1_u64;
    let mut buf = vec![0_u8; 65_536];
    let mut tick = tokio::time::interval_at(
        tokio::time::Instant::now() + RETRANSMIT,
        RETRANSMIT,
    );
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let step = tokio::select! {
            biased;
            _ = stop.cancelled() => Step::Stop,
            _ = tick.tick() => Step::Tick,
            cmd = cmd_rx.recv() => match cmd {
                Some(cmd) => Step::Cmd(cmd),
                None => Step::Stop,
            },
            rec = socket.recv_from(&mut buf) => match rec {
                Ok((n, from)) => Step::Datagram {
                    from,
                    bytes: buf[..n].to_vec(),
                },
                Err(_) => Step::Stop,
            },
        };
        match step {
            Step::Stop => break,
            Step::Idle => {}
            Step::Tick => {
                tick_lives(&mut lives, &socket).await;
                tick_pending(&mut pending, &socket).await;
            }
            Step::Cmd(cmd) => {
                let id = match &cmd {
                    Cmd::Record { id, .. } | Cmd::Closed { id } => *id,
                };
                if let Some(index) = lives.iter().position(|live| live.id == id)
                    && !on_cmd(&mut lives[index], &socket, cmd).await
                {
                    lives.swap_remove(index);
                }
            }
            Step::Datagram { from, bytes } => {
                if !on_datagram(
                    &socket,
                    local_port,
                    from,
                    &bytes,
                    &mut lives,
                    &mut pending,
                    &mut next_id,
                    &cmd_tx,
                    &accept_tx,
                )
                .await
                {
                    break;
                }
            }
        }
    }
}

async fn drive_client(
    socket: impl PacketPipe,
    mut live: Live,
    mut cmd_rx: mpsc::UnboundedReceiver<Cmd>,
) {
    let mut buf = vec![0_u8; 65_536];
    let mut tick = tokio::time::interval_at(
        tokio::time::Instant::now() + RETRANSMIT,
        RETRANSMIT,
    );
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let step = tokio::select! {
            biased;
            _ = tick.tick() => Step::Tick,
            cmd = cmd_rx.recv() => match cmd {
                Some(cmd) => Step::Cmd(cmd),
                None => Step::Stop,
            },
            rec = socket.pull(&mut buf, None) => match rec {
                Ok(Some(n)) => Step::Datagram {
                    from: SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)),
                    bytes: buf[..n].to_vec(),
                },
                Ok(None) => Step::Idle,
                Err(_) => Step::Stop,
            },
        };
        let keep = match step {
            Step::Stop => false,
            Step::Idle => true,
            Step::Tick => retransmit(&mut live, &socket).await,
            Step::Cmd(cmd) => on_cmd(&mut live, &socket, cmd).await,
            Step::Datagram { bytes, .. } => on_packet(&mut live, &socket, &bytes).await,
        };
        if !keep {
            break;
        }
    }
}

async fn handshake_client(
    socket: &impl PacketPipe,
    local_port: u16,
    peer_port: u16,
    heartbeat: bool,
) -> io::Result<Keys> {
    let local_tag = fresh_tag();
    let local_tsn = fresh_tag();
    let init = Init {
        tag: local_tag,
        rwnd: A_RWND,
        out_streams: 1,
        in_streams: 1,
        tsn: local_tsn,
    };
    let init_packet = packet(local_port, peer_port, 0, &chunk_init(&init));
    let init_ack = resend_until(socket, None, &init_packet, |bytes| {
        chunk_of(bytes, local_port, peer_port, local_tag, CHUNK_INIT_ACK).is_some()
    })
    .await?;
    let parsed = parse(&init_ack).ok_or_else(not_established)?;
    let chunk = parsed.chunks.first().ok_or_else(not_established)?;
    let peer = decode_init(chunk.body).ok_or_else(not_established)?;
    let cookie = find_param(&chunk.body[16.min(chunk.body.len())..], PARAM_COOKIE)
        .ok_or_else(not_established)?
        .to_vec();
    if peer.tag == 0 || peer.out_streams == 0 || peer.in_streams == 0 || cookie.len() < 4 {
        return Err(not_established());
    }
    let echo = packet(local_port, peer_port, peer.tag, &chunk_cookie_echo(&cookie));
    let _cookie_ack = resend_until(socket, None, &echo, |bytes| {
        chunk_of(bytes, local_port, peer_port, local_tag, CHUNK_COOKIE_ACK).is_some()
    })
    .await?;
    if heartbeat {
        let mut info = [0_u8; 8];
        info[..4].copy_from_slice(&local_tag.to_be_bytes());
        info[4..].copy_from_slice(&local_tsn.to_be_bytes());
        let heartbeat = packet(local_port, peer_port, peer.tag, &chunk_heartbeat(&info));
        let ack = resend_until(socket, None, &heartbeat, |bytes| {
            let Some(chunk) = chunk_of(bytes, local_port, peer_port, local_tag, CHUNK_HEARTBEAT_ACK)
            else {
                return false;
            };
            find_param(chunk.body, PARAM_HEARTBEAT) == Some(info.as_slice())
        })
        .await?;
        let _ = ack;
    }
    Ok(Keys {
        local_tag,
        peer_tag: peer.tag,
        local_tsn,
        peer_tsn: peer.tsn,
        local_port,
        peer_port,
    })
}

fn offered_init(bytes: &[u8], local_port: u16, from: SocketAddr) -> Option<Init> {
    let parsed = parse(bytes)?;
    if parsed.vtag != 0 || parsed.dst != local_port || parsed.src != from.port() {
        return None;
    }
    let chunk = parsed.chunks.first()?;
    if chunk.kind != CHUNK_INIT {
        return None;
    }
    let init = decode_init(chunk.body)?;
    if init.tag == 0 || init.out_streams == 0 || init.in_streams == 0 {
        return None;
    }
    Some(init)
}

fn begin_handshake(local_port: u16, peer: SocketAddr, remote: &Init) -> PendingHs {
    let local_tag = fresh_tag();
    let local_tsn = fresh_tag();
    let keys = Keys {
        local_tag,
        peer_tag: remote.tag,
        local_tsn,
        peer_tsn: remote.tsn,
        local_port,
        peer_port: peer.port(),
    };
    let offered = Init {
        tag: local_tag,
        rwnd: A_RWND,
        out_streams: 1,
        in_streams: 1,
        tsn: local_tsn,
    };
    let cookie = cookie_bytes(local_tag, remote.tag, local_tsn, remote.tsn);
    let init_ack = packet(
        local_port,
        peer.port(),
        remote.tag,
        &chunk_init_ack(&offered, &cookie),
    );
    PendingHs {
        peer,
        keys,
        cookie,
        phase: Shake::Cookie,
        outbound: init_ack,
        tries: 0,
        deadline: tokio::time::Instant::now() + RETRANSMIT,
    }
}

fn advance(hs: &mut PendingHs, local_port: u16, bytes: &[u8]) -> ShakeStep {
    let peer = hs.peer;
    match hs.phase {
        Shake::Cookie => {
            if is_same_init(bytes, local_port, peer, hs.keys.peer_tag) {
                return ShakeStep::Wait;
            }
            let Some(chunk) = chunk_of(
                bytes,
                local_port,
                peer.port(),
                hs.keys.local_tag,
                CHUNK_COOKIE_ECHO,
            ) else {
                return ShakeStep::Wait;
            };
            if chunk.body != hs.cookie.as_slice() {
                return ShakeStep::Wait;
            }
            let ack = packet(local_port, peer.port(), hs.keys.peer_tag, &chunk_cookie_ack());
            hs.phase = Shake::Heartbeat;
            hs.outbound = ack.clone();
            hs.tries = 0;
            hs.deadline = tokio::time::Instant::now() + RETRANSMIT;
            ShakeStep::Send(ack)
        }
        Shake::Heartbeat => {
            let Some(chunk) = chunk_of(
                bytes,
                local_port,
                peer.port(),
                hs.keys.local_tag,
                CHUNK_HEARTBEAT,
            ) else {
                return ShakeStep::Wait;
            };
            let info = find_param(chunk.body, PARAM_HEARTBEAT).unwrap_or(&[]);
            let ack = packet(
                local_port,
                peer.port(),
                hs.keys.peer_tag,
                &chunk_heartbeat_ack(info),
            );
            ShakeStep::Ready { keys: hs.keys, ack }
        }
    }
}

async fn on_datagram(
    socket: &UdpSocket,
    local_port: u16,
    from: SocketAddr,
    bytes: &[u8],
    lives: &mut Vec<Live>,
    pending: &mut Vec<PendingHs>,
    next_id: &mut u64,
    cmd_tx: &mpsc::UnboundedSender<Cmd>,
    accept_tx: &mpsc::UnboundedSender<UdpSctpStream>,
) -> bool {
    if let Some(init) = offered_init(bytes, local_port, from) {
        if let Some(index) = pending
            .iter()
            .position(|hs| hs.peer == from && hs.keys.peer_tag == init.tag)
        {
            let packet = pending[index].outbound.clone();
            let _ = emit(socket, Some(from), &packet).await;
            return true;
        }
        let open = lives.iter().any(|live| {
            live.dest == Some(from)
                && live.keys.peer_tag == init.tag
                && matches!(live.phase, Phase::Open)
        });
        if open {
            return true;
        }
        lives.retain(|live| live.dest != Some(from));
        pending.retain(|hs| hs.peer != from);
        let hs = begin_handshake(local_port, from, &init);
        if emit(socket, Some(from), &hs.outbound).await.is_ok() {
            pending.push(hs);
        }
        return true;
    }
    if let Some(index) = pending.iter().position(|hs| hs.peer == from) {
        match advance(&mut pending[index], local_port, bytes) {
            ShakeStep::Wait => return true,
            ShakeStep::Send(packet) => {
                if emit(socket, Some(from), &packet).await.is_err() {
                    pending.swap_remove(index);
                }
                return true;
            }
            ShakeStep::Ready { keys, ack } => {
                if emit(socket, Some(from), &ack).await.is_err() {
                    return true;
                }
                pending.swap_remove(index);
                return admit(lives, next_id, keys, from, cmd_tx, accept_tx);
            }
        }
    }
    if let Some(index) = lives.iter().position(|live| live.dest == Some(from))
        && !on_packet(&mut lives[index], socket, bytes).await
    {
        lives.swap_remove(index);
    }
    true
}

fn admit(
    lives: &mut Vec<Live>,
    next_id: &mut u64,
    keys: Keys,
    from: SocketAddr,
    cmd_tx: &mpsc::UnboundedSender<Cmd>,
    accept_tx: &mpsc::UnboundedSender<UdpSctpStream>,
) -> bool {
    let id = *next_id;
    *next_id = next_id.wrapping_add(1);
    let (inbound_tx, inbound_rx) = mpsc::unbounded_channel();
    let stream = UdpSctpStream::from_ends(inbound_rx, cmd_tx.clone(), id);
    lives.push(Live::open(id, keys, Some(from), inbound_tx));
    accept_tx.send(stream).is_ok()
}

async fn tick_lives(lives: &mut Vec<Live>, socket: &UdpSocket) {
    let mut index = 0;
    while index < lives.len() {
        if retransmit(&mut lives[index], socket).await {
            index += 1;
        } else {
            lives.swap_remove(index);
        }
    }
}

async fn tick_pending(pending: &mut Vec<PendingHs>, socket: &UdpSocket) {
    let now = tokio::time::Instant::now();
    let mut index = 0;
    while index < pending.len() {
        if now < pending[index].deadline {
            index += 1;
            continue;
        }
        pending[index].tries = pending[index].tries.saturating_add(1);
        if pending[index].tries >= ATTEMPTS {
            pending.swap_remove(index);
            continue;
        }
        let peer = pending[index].peer;
        let packet = pending[index].outbound.clone();
        pending[index].deadline = now + RETRANSMIT;
        if emit(socket, Some(peer), &packet).await.is_err() {
            pending.swap_remove(index);
            continue;
        }
        index += 1;
    }
}

fn is_same_init(bytes: &[u8], local_port: u16, peer: SocketAddr, tag: u32) -> bool {
    let Some(parsed) = parse(bytes) else {
        return false;
    };
    if parsed.vtag != 0 || parsed.dst != local_port || parsed.src != peer.port() {
        return false;
    }
    let Some(chunk) = parsed.chunks.first() else {
        return false;
    };
    chunk.kind == CHUNK_INIT && decode_init(chunk.body).is_some_and(|init| init.tag == tag)
}

async fn resend_until<F>(
    socket: &impl PacketPipe,
    peer: Option<SocketAddr>,
    packet: &[u8],
    mut accept: F,
) -> io::Result<Vec<u8>>
where
    F: FnMut(&[u8]) -> bool,
{
    let mut buf = vec![0_u8; 65_536];
    for _ in 0..ATTEMPTS {
        emit(socket, peer, packet).await?;
        let deadline = tokio::time::Instant::now() + RETRANSMIT;
        loop {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            if left.is_zero() {
                break;
            }
            let received = tokio::time::timeout(left, recv_packet(socket, peer, &mut buf)).await;
            match received {
                Ok(Ok(Some(n))) if accept(&buf[..n]) => return Ok(buf[..n].to_vec()),
                Ok(Ok(_)) => continue,
                Ok(Err(error)) => return Err(error),
                Err(_) => break,
            }
        }
    }
    Err(not_established())
}

async fn recv_packet(
    socket: &impl PacketPipe,
    peer: Option<SocketAddr>,
    buf: &mut [u8],
) -> io::Result<Option<usize>> {
    socket.pull(buf, peer).await
}

fn ignored_udp(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionRefused | io::ErrorKind::ConnectionReset
    )
}

async fn on_cmd(live: &mut Live, socket: &impl PacketPipe, cmd: Cmd) -> bool {
    let id = match &cmd {
        Cmd::Record { id, .. } | Cmd::Closed { id } => *id,
    };
    if id != live.id {
        return true;
    }
    match cmd {
        Cmd::Record { bytes, .. } => {
            if !matches!(live.phase, Phase::Open) {
                return true;
            }
            let Some(packet) = data_packet(live, &bytes) else {
                return false;
            };
            emit(socket, live.dest, &packet).await.is_ok()
        }
        Cmd::Closed { .. } => {
            if !matches!(live.phase, Phase::Open) {
                return true;
            }
            let packet = packet(
                live.keys.local_port,
                live.keys.peer_port,
                live.keys.peer_tag,
                &chunk_shutdown(live.expect_tsn.wrapping_sub(1)),
            );
            live.phase = Phase::ShutSent;
            live.closing = Some(packet.clone());
            live.close_tries = 0;
            emit(socket, live.dest, &packet).await.is_ok()
        }
    }
}

async fn on_packet(live: &mut Live, socket: &impl PacketPipe, bytes: &[u8]) -> bool {
    let Some(parsed) = parse(bytes) else {
        return true;
    };
    if parsed.dst != live.keys.local_port
        || parsed.src != live.keys.peer_port
        || parsed.vtag != live.keys.local_tag
    {
        return true;
    }
    let chunks: Vec<(u8, u8, Vec<u8>)> = parsed
        .chunks
        .iter()
        .map(|chunk| (chunk.kind, chunk.flags, chunk.body.to_vec()))
        .collect();
    for (kind, flags, body) in chunks {
        let keep = match kind {
            CHUNK_ABORT => {
                live.eof_reader();
                false
            }
            CHUNK_DATA => {
                let chunk = RawChunk {
                    kind,
                    flags,
                    body: &body,
                };
                on_data(live, socket, &chunk).await
            }
            CHUNK_SACK => {
                if let Some(cum) = sack_cum(&body) {
                    ack_through(live, cum);
                }
                true
            }
            CHUNK_HEARTBEAT => {
                let info = find_param(&body, PARAM_HEARTBEAT).unwrap_or(&[]).to_vec();
                let ack = packet(
                    live.keys.local_port,
                    live.keys.peer_port,
                    live.keys.peer_tag,
                    &chunk_heartbeat_ack(&info),
                );
                emit(socket, live.dest, &ack).await.is_ok()
            }
            CHUNK_SHUTDOWN => {
                live.eof_reader();
                let ack = packet(
                    live.keys.local_port,
                    live.keys.peer_port,
                    live.keys.peer_tag,
                    &chunk_shutdown_ack(),
                );
                live.phase = Phase::ShutRecv;
                live.closing = Some(ack.clone());
                live.close_tries = 0;
                emit(socket, live.dest, &ack).await.is_ok()
            }
            CHUNK_SHUTDOWN_ACK => {
                let complete = packet(
                    live.keys.local_port,
                    live.keys.peer_port,
                    live.keys.peer_tag,
                    &chunk_shutdown_complete(),
                );
                let _ = emit(socket, live.dest, &complete).await;
                live.eof_reader();
                false
            }
            CHUNK_SHUTDOWN_COMPLETE => {
                live.eof_reader();
                false
            }
            _ => true,
        };
        if !keep {
            return false;
        }
    }
    true
}

async fn on_data(live: &mut Live, socket: &impl PacketPipe, chunk: &RawChunk<'_>) -> bool {
    let Some(data) = decode_data(chunk) else {
        return true;
    };
    if !data_is_one_record(data.flags) || data.stream != 0 || data.ppid != 0 {
        return true;
    }
    if data.tsn == live.expect_tsn {
        if !data.user.is_empty() {
            let gone = match live.inbound.as_ref() {
                Some(tx) => tx.send(data.user.to_vec()).is_err(),
                None => true,
            };
            if gone {
                return false;
            }
        }
        live.expect_tsn = live.expect_tsn.wrapping_add(1);
    } else if !tsn_le(data.tsn, live.expect_tsn.wrapping_sub(1)) {
        return true;
    }
    let sack = packet(
        live.keys.local_port,
        live.keys.peer_port,
        live.keys.peer_tag,
        &chunk_sack(live.expect_tsn.wrapping_sub(1)),
    );
    emit(socket, live.dest, &sack).await.is_ok()
}

fn data_packet(live: &mut Live, user: &[u8]) -> Option<Vec<u8>> {
    let chunk_len = 16_usize.checked_add(user.len())?;
    if chunk_len > usize::from(u16::MAX) {
        return None;
    }
    let tsn = live.next_tsn;
    let ssn = live.next_ssn;
    live.next_tsn = live.next_tsn.wrapping_add(1);
    live.next_ssn = live.next_ssn.wrapping_add(1);
    let chunk = chunk_data(tsn, ssn, user);
    let packet = packet(
        live.keys.local_port,
        live.keys.peer_port,
        live.keys.peer_tag,
        &chunk,
    );
    live.unacked.push(Pending {
        tsn,
        packet: packet.clone(),
        tries: 0,
    });
    Some(packet)
}

fn ack_through(live: &mut Live, cum: u32) {
    live.unacked.retain(|pending| !tsn_le(pending.tsn, cum));
}

fn tsn_le(tsn: u32, cum: u32) -> bool {
    cum.wrapping_sub(tsn) < (1 << 31)
}

async fn retransmit(live: &mut Live, socket: &impl PacketPipe) -> bool {
    if let Some(packet) = live.closing.clone() {
        live.close_tries = live.close_tries.saturating_add(1);
        if live.close_tries >= ATTEMPTS {
            live.eof_reader();
            return false;
        }
        if emit(socket, live.dest, &packet).await.is_err() {
            return false;
        }
    }
    for pending in &mut live.unacked {
        pending.tries = pending.tries.saturating_add(1);
        if pending.tries >= ATTEMPTS {
            live.eof_reader();
            return false;
        }
    }
    let packets: Vec<Vec<u8>> = live
        .unacked
        .iter()
        .map(|pending| pending.packet.clone())
        .collect();
    for packet in packets {
        if emit(socket, live.dest, &packet).await.is_err() {
            return false;
        }
    }
    true
}

async fn emit(socket: &impl PacketPipe, dest: Option<SocketAddr>, bytes: &[u8]) -> io::Result<()> {
    socket.push(bytes, dest).await
}

struct Init {
    tag: u32,
    rwnd: u32,
    out_streams: u16,
    in_streams: u16,
    tsn: u32,
}

struct RawChunk<'a> {
    kind: u8,
    flags: u8,
    body: &'a [u8],
}

struct Parsed<'a> {
    src: u16,
    dst: u16,
    vtag: u32,
    chunks: Vec<RawChunk<'a>>,
}

struct DataView<'a> {
    tsn: u32,
    stream: u16,
    _ssn: u16,
    ppid: u32,
    flags: u8,
    user: &'a [u8],
}

fn fresh_tag() -> u32 {
    use std::sync::atomic::{AtomicU32, Ordering};
    static N: AtomicU32 = AtomicU32::new(0xA5A5_0001);
    let tick = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.subsec_nanos())
        .unwrap_or(1);
    let mixed = N.fetch_add(0x9E37_79B9, Ordering::Relaxed) ^ tick;
    if mixed == 0 { 1 } else { mixed }
}

fn unspecified(addr: SocketAddr) -> SocketAddr {
    if addr.is_ipv4() {
        SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0))
    } else {
        SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0))
    }
}

fn not_established() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, NOT_ESTABLISHED)
}

fn stopped() -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionAborted, "SCTP listener stopped")
}

/// CRC32c (Castagnoli), reflected polynomial `0x82F63B78`.
fn crc32c(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFF;
    for &byte in data {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = 0_u32.wrapping_sub(crc & 1);
            crc = (crc >> 1) ^ (0x82F6_3B78 & mask);
        }
    }
    !crc
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) fn checksum_matches(packet: &[u8]) -> bool {
    checksum_ok(packet)
}

/// Write CRC32c into a packet whose checksum field the kernel left at zero.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) fn fill_checksum(packet: &mut [u8]) {
    if packet.len() >= 12 {
        stamp_checksum(packet);
    }
}

/// RFC 9260 Appendix A stores the reflected remainder little-endian on the wire.
fn stamp_checksum(packet: &mut [u8]) {
    packet[8..12].fill(0);
    let crc = crc32c(packet);
    packet[8..12].copy_from_slice(&crc.to_le_bytes());
}

/// IPv4 header plus the SCTP common header, or nothing when the frame is not protocol 132.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) fn ipv4_sctp_range(frame: &[u8]) -> Option<(usize, usize)> {
    if frame.len() < 20 || frame[0] >> 4 != 4 {
        return None;
    }
    let ihl = usize::from(frame[0] & 0x0f) * 4;
    if ihl < 20 || frame.len() < ihl + 12 || frame[9] != 132 {
        return None;
    }
    let total = usize::from(u16::from_be_bytes([frame[2], frame[3]]));
    if total < ihl + 12 || total > frame.len() {
        return None;
    }
    Some((ihl, total))
}

fn checksum_ok(packet: &[u8]) -> bool {
    if packet.len() < 12 {
        return false;
    }
    let found = u32::from_le_bytes(packet[8..12].try_into().unwrap_or([0; 4]));
    let mut zeroed = packet.to_vec();
    zeroed[8..12].fill(0);
    crc32c(&zeroed) == found
}

fn packet(src: u16, dst: u16, vtag: u32, chunk: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(12 + chunk.len() + 3);
    out.extend_from_slice(&src.to_be_bytes());
    out.extend_from_slice(&dst.to_be_bytes());
    out.extend_from_slice(&vtag.to_be_bytes());
    out.extend_from_slice(&[0, 0, 0, 0]);
    out.extend_from_slice(chunk);
    while out.len() % 4 != 0 {
        out.push(0);
    }
    stamp_checksum(&mut out);
    out
}

fn parse(packet: &[u8]) -> Option<Parsed<'_>> {
    if packet.len() < 16 || !checksum_ok(packet) {
        return None;
    }
    let src = u16::from_be_bytes(packet[0..2].try_into().ok()?);
    let dst = u16::from_be_bytes(packet[2..4].try_into().ok()?);
    let vtag = u32::from_be_bytes(packet[4..8].try_into().ok()?);
    let mut chunks = Vec::new();
    let mut off = 12_usize;
    while off + 4 <= packet.len() {
        let kind = packet[off];
        let flags = packet[off + 1];
        let len = u16::from_be_bytes([packet[off + 2], packet[off + 3]]) as usize;
        if len < 4 || off + len > packet.len() {
            return None;
        }
        chunks.push(RawChunk {
            kind,
            flags,
            body: &packet[off + 4..off + len],
        });
        let next = off + ((len + 3) & !3);
        if next <= off {
            return None;
        }
        off = next;
    }
    Some(Parsed {
        src,
        dst,
        vtag,
        chunks,
    })
}

fn chunk_of(
    bytes: &[u8],
    local_port: u16,
    peer_port: u16,
    vtag: u32,
    kind: u8,
) -> Option<RawChunk<'_>> {
    let parsed = parse(bytes)?;
    if parsed.dst != local_port || parsed.src != peer_port || parsed.vtag != vtag {
        return None;
    }
    let chunk = parsed.chunks.into_iter().find(|chunk| chunk.kind == kind)?;
    Some(chunk)
}

fn chunk_header(kind: u8, flags: u8, len: u16) -> [u8; 4] {
    let len = len.to_be_bytes();
    [kind, flags, len[0], len[1]]
}

fn chunk_init(init: &Init) -> Vec<u8> {
    let mut chunk = Vec::with_capacity(20);
    chunk.extend_from_slice(&chunk_header(CHUNK_INIT, 0, 20));
    push_init(&mut chunk, init);
    chunk
}

fn chunk_init_ack(init: &Init, cookie: &[u8]) -> Vec<u8> {
    let param_len = 4 + cookie.len();
    let chunk_len = 20 + param_len;
    let mut chunk = Vec::with_capacity(chunk_len);
    chunk.extend_from_slice(&chunk_header(
        CHUNK_INIT_ACK,
        0,
        u16::try_from(chunk_len).unwrap_or(u16::MAX),
    ));
    push_init(&mut chunk, init);
    chunk.extend_from_slice(&PARAM_COOKIE.to_be_bytes());
    chunk.extend_from_slice(&(u16::try_from(param_len).unwrap_or(u16::MAX)).to_be_bytes());
    chunk.extend_from_slice(cookie);
    chunk
}

fn push_init(chunk: &mut Vec<u8>, init: &Init) {
    chunk.extend_from_slice(&init.tag.to_be_bytes());
    chunk.extend_from_slice(&init.rwnd.to_be_bytes());
    chunk.extend_from_slice(&init.out_streams.to_be_bytes());
    chunk.extend_from_slice(&init.in_streams.to_be_bytes());
    chunk.extend_from_slice(&init.tsn.to_be_bytes());
}

fn decode_init(body: &[u8]) -> Option<Init> {
    if body.len() < 16 {
        return None;
    }
    Some(Init {
        tag: u32::from_be_bytes(body[0..4].try_into().ok()?),
        rwnd: u32::from_be_bytes(body[4..8].try_into().ok()?),
        out_streams: u16::from_be_bytes(body[8..10].try_into().ok()?),
        in_streams: u16::from_be_bytes(body[10..12].try_into().ok()?),
        tsn: u32::from_be_bytes(body[12..16].try_into().ok()?),
    })
}

fn cookie_bytes(local_tag: u32, peer_tag: u32, local_tsn: u32, peer_tsn: u32) -> Vec<u8> {
    let mut cookie = Vec::with_capacity(20);
    cookie.extend_from_slice(COOKIE_MAGIC);
    cookie.extend_from_slice(&local_tag.to_be_bytes());
    cookie.extend_from_slice(&peer_tag.to_be_bytes());
    cookie.extend_from_slice(&local_tsn.to_be_bytes());
    cookie.extend_from_slice(&peer_tsn.to_be_bytes());
    cookie
}

fn chunk_cookie_echo(cookie: &[u8]) -> Vec<u8> {
    let len = 4 + cookie.len();
    let mut chunk = Vec::with_capacity(len);
    chunk.extend_from_slice(&chunk_header(
        CHUNK_COOKIE_ECHO,
        0,
        u16::try_from(len).unwrap_or(u16::MAX),
    ));
    chunk.extend_from_slice(cookie);
    chunk
}

fn chunk_cookie_ack() -> Vec<u8> {
    chunk_header(CHUNK_COOKIE_ACK, 0, 4).to_vec()
}

fn chunk_heartbeat(info: &[u8]) -> Vec<u8> {
    chunk_with_info(CHUNK_HEARTBEAT, info)
}

fn chunk_heartbeat_ack(info: &[u8]) -> Vec<u8> {
    chunk_with_info(CHUNK_HEARTBEAT_ACK, info)
}

fn chunk_with_info(kind: u8, info: &[u8]) -> Vec<u8> {
    let param_len = 4 + info.len();
    let chunk_len = 4 + param_len;
    let mut chunk = Vec::with_capacity(chunk_len);
    chunk.extend_from_slice(&chunk_header(
        kind,
        0,
        u16::try_from(chunk_len).unwrap_or(u16::MAX),
    ));
    chunk.extend_from_slice(&PARAM_HEARTBEAT.to_be_bytes());
    chunk.extend_from_slice(&(u16::try_from(param_len).unwrap_or(u16::MAX)).to_be_bytes());
    chunk.extend_from_slice(info);
    chunk
}

fn chunk_data(tsn: u32, ssn: u16, user: &[u8]) -> Vec<u8> {
    let len = 16 + user.len();
    let mut chunk = Vec::with_capacity(len);
    chunk.extend_from_slice(&chunk_header(
        CHUNK_DATA,
        DATA_BEGIN_END | DATA_SACK_IMMEDIATELY,
        u16::try_from(len).unwrap_or(u16::MAX),
    ));
    chunk.extend_from_slice(&tsn.to_be_bytes());
    chunk.extend_from_slice(&0_u16.to_be_bytes());
    chunk.extend_from_slice(&ssn.to_be_bytes());
    chunk.extend_from_slice(&0_u32.to_be_bytes());
    chunk.extend_from_slice(user);
    chunk
}

fn decode_data<'a>(chunk: &'a RawChunk<'a>) -> Option<DataView<'a>> {
    if chunk.body.len() < 12 {
        return None;
    }
    Some(DataView {
        tsn: u32::from_be_bytes(chunk.body[0..4].try_into().ok()?),
        stream: u16::from_be_bytes(chunk.body[4..6].try_into().ok()?),
        _ssn: u16::from_be_bytes(chunk.body[6..8].try_into().ok()?),
        ppid: u32::from_be_bytes(chunk.body[8..12].try_into().ok()?),
        flags: chunk.flags,
        user: &chunk.body[12..],
    })
}

fn chunk_sack(cum: u32) -> Vec<u8> {
    let mut chunk = Vec::with_capacity(16);
    chunk.extend_from_slice(&chunk_header(CHUNK_SACK, 0, 16));
    chunk.extend_from_slice(&cum.to_be_bytes());
    chunk.extend_from_slice(&A_RWND.to_be_bytes());
    chunk.extend_from_slice(&0_u16.to_be_bytes());
    chunk.extend_from_slice(&0_u16.to_be_bytes());
    chunk
}

fn sack_cum(body: &[u8]) -> Option<u32> {
    if body.len() < 4 {
        return None;
    }
    Some(u32::from_be_bytes(body[0..4].try_into().ok()?))
}

fn chunk_shutdown(cum: u32) -> Vec<u8> {
    let mut chunk = Vec::with_capacity(8);
    chunk.extend_from_slice(&chunk_header(CHUNK_SHUTDOWN, 0, 8));
    chunk.extend_from_slice(&cum.to_be_bytes());
    chunk
}

fn chunk_shutdown_ack() -> Vec<u8> {
    chunk_header(CHUNK_SHUTDOWN_ACK, 0, 4).to_vec()
}

fn chunk_shutdown_complete() -> Vec<u8> {
    chunk_header(CHUNK_SHUTDOWN_COMPLETE, 0, 4).to_vec()
}

fn find_param(body: &[u8], want: u16) -> Option<&[u8]> {
    let mut off = 0_usize;
    while off + 4 <= body.len() {
        let kind = u16::from_be_bytes([body[off], body[off + 1]]);
        let len = u16::from_be_bytes([body[off + 2], body[off + 3]]) as usize;
        if len < 4 || off + len > body.len() {
            return None;
        }
        if kind == want {
            return Some(&body[off + 4..off + len]);
        }
        let next = off + ((len + 3) & !3);
        if next <= off {
            return None;
        }
        off = next;
    }
    None
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;

    #[test]
    fn crc32c_of_the_known_string() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
    }

    #[test]
    fn checksum_is_little_endian_on_the_wire() {
        let pkt = packet(1, 2, 0, &chunk_cookie_ack());
        let mut zeroed = pkt.clone();
        zeroed[8..12].fill(0);
        assert_eq!(&pkt[8..12], &crc32c(&zeroed).to_le_bytes());
        let mut flipped = pkt.clone();
        flipped[8] ^= 0xff;
        assert!(parse(&flipped).is_none());
    }

    #[test]
    fn zero_checksum_is_filled_for_an_offloaded_packet() {
        let pkt = packet(1, 2, 0, &chunk_cookie_ack());
        let mut offloaded = pkt.clone();
        offloaded[8..12].fill(0);
        assert!(!checksum_matches(&offloaded));
        fill_checksum(&mut offloaded);
        assert_eq!(offloaded, pkt);
        assert!(parse(&offloaded).is_some());
    }

    #[test]
    fn data_chunk_is_one_ordered_record() {
        let chunk = chunk_data(7, 1, br#"{"jsonrpc":"2.0"}"#);
        assert_eq!(chunk[0], CHUNK_DATA);
        assert_eq!(chunk[1], DATA_BEGIN_END | DATA_SACK_IMMEDIATELY);
        assert_eq!(chunk[1] & DATA_SACK_IMMEDIATELY, DATA_SACK_IMMEDIATELY);
        assert_eq!(chunk[1] & 0x04, 0);
        assert!(data_is_one_record(chunk[1]));
        assert!(data_is_one_record(DATA_BEGIN_END));
        assert!(!data_is_one_record(DATA_BEGIN_END | 0x04));
        assert_eq!(&chunk[8..10], &0_u16.to_be_bytes());
        assert_eq!(&chunk[12..16], &0_u32.to_be_bytes());
        assert!(parse(&packet(1, 2, 9, &chunk)).is_some());
    }

    #[test]
    fn handshake_chunks_use_the_rfc_types() {
        let init = Init {
            tag: 3,
            rwnd: A_RWND,
            out_streams: 1,
            in_streams: 1,
            tsn: 9,
        };
        let cookie = cookie_bytes(1, 2, 3, 4);
        assert_eq!(chunk_init(&init)[0], CHUNK_INIT);
        assert_eq!(chunk_init_ack(&init, &cookie)[0], CHUNK_INIT_ACK);
        assert_eq!(chunk_cookie_echo(&cookie)[0], CHUNK_COOKIE_ECHO);
        assert_eq!(chunk_cookie_ack()[0], CHUNK_COOKIE_ACK);
        assert_eq!(chunk_heartbeat(&[1, 2, 3, 4])[0], CHUNK_HEARTBEAT);
        assert_eq!(chunk_heartbeat_ack(&[1, 2, 3, 4])[0], CHUNK_HEARTBEAT_ACK);
        assert_eq!(chunk_sack(1)[0], CHUNK_SACK);
        assert_eq!(chunk_shutdown(1)[0], CHUNK_SHUTDOWN);
        assert_eq!(chunk_shutdown_ack()[0], CHUNK_SHUTDOWN_ACK);
        assert_eq!(chunk_shutdown_complete()[0], CHUNK_SHUTDOWN_COMPLETE);
        assert_eq!(chunk_shutdown_complete()[1], 0);
    }

    #[test]
    fn ipv4_sctp_range_starts_after_the_header() {
        let mut frame = vec![0x45, 0, 0, 32, 0, 0, 0, 0, 64, 132, 0, 0];
        frame.extend_from_slice(&[127, 0, 0, 1, 127, 0, 0, 1]);
        frame.extend_from_slice(&[0, 1, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(frame.len(), 32);
        assert_eq!(ipv4_sctp_range(&frame), Some((20, 32)));
        let mut udp = frame.clone();
        udp[9] = 17;
        assert_eq!(ipv4_sctp_range(&udp), None);
        let mut short = frame.clone();
        short[0] = 0x46;
        assert_eq!(ipv4_sctp_range(&short), None);
    }

    #[test]
    fn cookie_echo_copies_the_peer_parameter() {
        let cookie = b"linux-state-cookie-not-jrpc";
        assert_ne!(&cookie[..4], COOKIE_MAGIC);
        let init = Init {
            tag: 0x1111_1111,
            rwnd: A_RWND,
            out_streams: 1,
            in_streams: 1,
            tsn: 0x2222_2222,
        };
        let ack = chunk_init_ack(&init, cookie);
        let found = find_param(&ack[20..], PARAM_COOKIE).expect("cookie");
        assert_eq!(found, cookie);
        let echo = chunk_cookie_echo(found);
        assert_eq!(echo[0], CHUNK_COOKIE_ECHO);
        assert_eq!(&echo[4..], cookie);
    }

    #[test]
    fn udp_path_follows_the_probe() {
        assert_eq!(udp_path_allowed(), crate::sctp_unavailable().is_some());
        assert!(!sctp_bind_rejected());
    }

    #[tokio::test]
    async fn closed_port_fails_without_the_kernel_refusal() {
        let connected = tokio::time::timeout(
            Duration::from_secs(3),
            UdpSctpStream::connect(SocketAddr::from((Ipv4Addr::LOCALHOST, 9))),
        )
        .await
        .expect("handshake deadline");
        let Err(error) = connected else {
            panic!("closed port opened an association");
        };
        let text = error.to_string();
        assert!(text.contains(NOT_ESTABLISHED), "{text}");
        assert!(!text.contains("SCTP is not available"), "{text}");
        assert!(!text.contains("SCTP connect timed out"), "{text}");
    }

    #[cfg(not(target_os = "linux"))]
    #[tokio::test]
    async fn ip_path_stays_closed_without_the_linux_socket() {
        let connected =
            UdpSctpStream::connect_ip(SocketAddr::from((Ipv4Addr::LOCALHOST, 9))).await;
        let Err(error) = connected else {
            panic!("host opened IPPROTO_SCTP");
        };
        let text = error.to_string();
        assert!(
            text.contains("SCTP IPPROTO_SCTP crate path is not open"),
            "{text}"
        );
        assert!(!text.contains("SCTP is not available"), "{text}");
        assert!(!text.contains("SCTP connect timed out"), "{text}");
    }

    #[tokio::test]
    async fn two_associations_carry_their_own_records() {
        let listener = UdpSctpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .unwrap();
        let addr = listener.local_addr();
        let server = tokio::spawn(async move {
            let first = listener.accept().await.unwrap();
            let (mut read, mut write) = first.into_split();
            assert_eq!(take_record(&mut read).await.unwrap(), b"one");
            put_record(&mut write, b"uno").await.unwrap();
            assert!(take_record(&mut read).await.is_err());
            let second = listener.accept().await.unwrap();
            let (mut read, mut write) = second.into_split();
            assert_eq!(take_record(&mut read).await.unwrap(), b"two");
            put_record(&mut write, b"dos").await.unwrap();
            assert!(take_record(&mut read).await.is_err());
        });
        let client = async move {
            let first = UdpSctpStream::connect(addr).await.unwrap();
            let (mut read, mut write) = first.into_split();
            put_record(&mut write, b"one").await.unwrap();
            assert_eq!(take_record(&mut read).await.unwrap(), b"uno");
            drop(write);
            drop(read);
            let second = UdpSctpStream::connect(addr).await.unwrap();
            let (mut read, mut write) = second.into_split();
            put_record(&mut write, b"two").await.unwrap();
            assert_eq!(take_record(&mut read).await.unwrap(), b"dos");
        };
        tokio::time::timeout(Duration::from_secs(4), async {
            let client = tokio::spawn(client);
            client.await.unwrap();
            server.await.unwrap();
        })
        .await
        .expect("association");
    }

    #[tokio::test]
    async fn first_association_keeps_its_record_when_another_peer_starts() {
        let listener = UdpSctpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .unwrap();
        let addr = listener.local_addr();
        let server = tokio::spawn(async move {
            let first = listener.accept().await.unwrap();
            let second = listener.accept().await.unwrap();
            let (mut read_a, mut write_a) = first.into_split();
            let (mut read_b, mut write_b) = second.into_split();
            assert_eq!(take_record(&mut read_a).await.unwrap(), b"first");
            assert_eq!(take_record(&mut read_b).await.unwrap(), b"second");
            put_record(&mut write_a, b"own-a").await.unwrap();
            put_record(&mut write_b, b"own-b").await.unwrap();
            let _ = take_record(&mut read_a).await;
            let _ = take_record(&mut read_b).await;
            drop(listener);
        });
        let client = async move {
            let first = UdpSctpStream::connect(addr).await.unwrap();
            let (mut read_a, mut write_a) = first.into_split();
            put_record(&mut write_a, b"first").await.unwrap();
            let second = UdpSctpStream::connect(addr).await.unwrap();
            let (mut read_b, mut write_b) = second.into_split();
            put_record(&mut write_b, b"second").await.unwrap();
            assert_eq!(take_record(&mut read_a).await.unwrap(), b"own-a");
            assert_eq!(take_record(&mut read_b).await.unwrap(), b"own-b");
            drop(write_a);
            drop(write_b);
        };
        tokio::time::timeout(Duration::from_secs(4), async {
            let client = tokio::spawn(client);
            client.await.unwrap();
            server.await.unwrap();
        })
        .await
        .expect("first record");
    }

    async fn put_record(write: &mut UdpSctpWrite, bytes: &[u8]) -> io::Result<()> {
        use tokio::io::AsyncWriteExt;
        write.write_all(bytes).await
    }

    async fn take_record(read: &mut UdpSctpRead) -> io::Result<Vec<u8>> {
        use tokio::io::AsyncReadExt;
        let mut len_buf = [0_u8; 4];
        read.read_exact(&mut len_buf).await?;
        let n = u32::from_be_bytes(len_buf) as usize;
        let mut body = vec![0_u8; n];
        read.read_exact(&mut body).await?;
        Ok(body)
    }
}
