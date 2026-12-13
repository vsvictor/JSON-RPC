//! Reader and writer for one unordered datagram association.
//!
//! `send` waits for the single document with the same id. `open_exchange`
//! returns the frame receiver before that document is read. Cancelling a call
//! drops that id and leaves the socket open. A dialect 3.0 stream is served
//! by the session. The reader releases that stream in the packet-number order
//! the header already stores.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    net::SocketAddr,
    sync::{
        Arc, Mutex as SyncMutex,
        atomic::{AtomicU32, AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use json_rpc_core::RpcId;
use serde_json::Value;
use json_rpc_transport::{
    AcceptHook, AssociationPermit, CancellationToken, ClientTransportFuture, ControlFuture, Egress,
    ExchangeFuture, JsonRpcProtocol, MessageFlow, RpcClientTransport, SHUTDOWN_DEADLINE,
    STREAM_BUFFER, SessionObserver, SessionProtocol, SessionSet, TransportContext, TransportError,
    shutdown_listener,
};
#[cfg(any(target_os = "linux", target_os = "android"))]
use json_rpc_transport::spawn_session;
use tokio::{
    sync::{Mutex, mpsc, oneshot},
    task::JoinHandle,
};

use crate::{
    codec::{
        KIND_ACK, KIND_PING, KIND_PONG, KIND_REQUEST, KIND_RESPONSE, Wire, Wrap, decode_app,
        decode_packet, encode_packet, encode_wsu2_document, encode_wsu2_ping, encode_wsu2_pong,
    },
    io::{self, Socket},
    reorder::{self, PacketOrder, Reorder},
};

const SSRC: u32 = 0x4a52_5032;
const SEEN_LIMIT: usize = 4096;
/// Silence after which a raw datagram peer that already holds a slot returns it.
/// The admission witnesses wait two seconds, so this pause stays past those waits.
const RAW_PEER_IDLE: Duration = Duration::from_secs(5);

#[derive(Clone, Copy)]
struct Profile {
    wire: Wire,
    wrap: Wrap,
    name: &'static str,
}

impl Profile {
    const fn new(wire: Wire, wrap: Wrap, name: &'static str) -> Self {
        Self { wire, wrap, name }
    }

    const fn udp() -> Self {
        Self::new(Wire::Udp, Wrap::Raw, "udp")
    }

    const fn rtp() -> Self {
        Self::new(Wire::Rtp, Wrap::Raw, "rtp")
    }

    const fn rudp() -> Self {
        Self::new(Wire::Rudp, Wrap::Raw, "rudp")
    }

    const fn udplite() -> Self {
        Self::new(Wire::Udp, Wrap::Raw, "udplite")
    }

    const fn dccp() -> Self {
        Self::new(Wire::Dccp, Wrap::Raw, "dccp")
    }

    const fn ws_udp() -> Self {
        Self::new(Wire::Udp, Wrap::Wsu2, "ws-udp")
    }

    const fn ws_rtp() -> Self {
        Self::new(Wire::Rtp, Wrap::Wsu2, "ws-rtp")
    }

    const fn ws_rudp() -> Self {
        Self::new(Wire::Rudp, Wrap::Wsu2, "ws-rudp")
    }

    const fn ws_udplite() -> Self {
        Self::new(Wire::Udp, Wrap::Wsu2, "ws-udplite")
    }

    const fn ws_dccp() -> Self {
        Self::new(Wire::Dccp, Wrap::Wsu2, "ws-dccp")
    }
}

#[derive(Clone, Copy)]
enum Side {
    Client,
    Server,
}

struct PacketIds {
    next_packet: AtomicU64,
    next_sequence: AtomicU32,
}

impl PacketIds {
    fn new() -> Self {
        Self {
            next_packet: AtomicU64::new(1),
            next_sequence: AtomicU32::new(0),
        }
    }

    fn next(&self) -> (u64, u32) {
        (
            self.next_packet.fetch_add(1, Ordering::Relaxed),
            self.next_sequence.fetch_add(1, Ordering::Relaxed),
        )
    }
}

struct Datagram {
    peer: SocketAddr,
    bytes: Vec<u8>,
}

#[derive(Clone)]
struct Reply {
    outgoing: mpsc::Sender<Datagram>,
    ids: Arc<PacketIds>,
    profile: Profile,
    side: Side,
    peer: SocketAddr,
}

struct Seen {
    order: VecDeque<u64>,
    ids: HashSet<u64>,
}

impl Seen {
    fn remember(&mut self, id: u64) -> bool {
        if !self.ids.insert(id) {
            return false;
        }
        self.order.push_back(id);
        if self.order.len() > SEEN_LIMIT {
            if let Some(old) = self.order.pop_front() {
                self.ids.remove(&old);
            }
        }
        true
    }
}

impl Default for Seen {
    fn default() -> Self {
        Self {
            order: VecDeque::new(),
            ids: HashSet::new(),
        }
    }
}

type BatchWaiter = oneshot::Sender<Result<Option<Bytes>, TransportError>>;
type BatchSlot = SyncMutex<Option<BatchWaiter>>;

struct ClientInner {
    outgoing: mpsc::Sender<Datagram>,
    ids: Arc<PacketIds>,
    profile: Profile,
    pending: Mutex<HashMap<RpcId, Slot>>,
    reorder: Mutex<Reorder>,
    peer: SocketAddr,
    pong: Arc<SyncMutex<Option<oneshot::Sender<()>>>>,
    observer: Arc<SyncMutex<Option<SessionObserver>>>,
    /// One in-flight JSON array that contains a request id.
    batch: Arc<BatchSlot>,
}

impl ClientInner {
    fn reply(&self) -> Reply {
        Reply {
            outgoing: self.outgoing.clone(),
            ids: Arc::clone(&self.ids),
            profile: self.profile,
            side: Side::Client,
            peer: self.peer,
        }
    }
}

struct Shared {
    inner: Arc<ClientInner>,
    stop: CancellationToken,
}

impl Drop for Shared {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl Shared {
    fn spawn(socket: Socket, peer: SocketAddr, profile: Profile) -> Self {
        let stop = CancellationToken::new();
        let (outgoing, incoming) = mpsc::channel(STREAM_BUFFER);
        let ids = Arc::new(PacketIds::new());
        let socket = Arc::new(socket);
        let writer_stop = stop.clone();
        let writer_socket = Arc::clone(&socket);
        tokio::spawn(async move {
            write_loop(writer_socket, incoming, writer_stop).await;
        });
        let inner = Arc::new(ClientInner {
            outgoing,
            ids,
            profile,
            pending: Mutex::new(HashMap::new()),
            reorder: Mutex::new(Reorder::default()),
            peer,
            pong: Arc::new(SyncMutex::new(None)),
            observer: Arc::new(SyncMutex::new(None)),
            batch: Arc::new(BatchSlot::new(None)),
        });
        let reader_stop = stop.clone();
        let reader_inner = Arc::clone(&inner);
        tokio::spawn(async move {
            client_read_loop(socket, reader_inner, reader_stop).await;
        });
        Self { inner, stop }
    }
}

macro_rules! unordered_client {
    ($name:ident, $doc:literal) => {
        #[doc = $doc]
        pub struct $name {
            shared: Shared,
        }

        impl RpcClientTransport for $name {
            fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
                send_message(&self.shared.inner, message)
            }

            fn message_flow(&self) -> MessageFlow {
                MessageFlow::UnorderedDuplex
            }

            fn open_exchange<'a>(
                &'a self,
                message: Bytes,
                cancel: CancellationToken,
                buffer: usize,
            ) -> ExchangeFuture<'a> {
                open_message(&self.shared.inner, message, cancel, buffer)
            }

            fn supports_transport_ping(&self) -> bool {
                supports_datagram_ping(self.shared.inner.profile)
            }

            fn transport_ping<'a>(&'a self) -> ControlFuture<'a> {
                Box::pin(client_ping(&self.shared.inner))
            }

            fn set_session_observer(&self, observer: SessionObserver) {
                let mut guard = match self.shared.inner.observer.lock() {
                    Ok(guard) => guard,
                    Err(poison) => poison.into_inner(),
                };
                *guard = Some(observer);
            }
        }
    };
}

unordered_client!(
    UdpClientTransport,
    "UDP client. Each JSON document is one `JRP2` datagram."
);
unordered_client!(
    RtpClientTransport,
    "RTP client. JSON uses payload type 96. Transport ack, ping, and pong are RTCP APP."
);
unordered_client!(
    RudpClientTransport,
    "RUDP client. Each JSON document is one `RUDP` datagram."
);
unordered_client!(
    UdpLiteClientTransport,
    "UDP-Lite client. The payload is the same `JRP2` datagram as UDP."
);
unordered_client!(
    DccpClientTransport,
    "DCCP client. The datagram is the JSON document, with no extra header."
);
unordered_client!(
    WsUdpClientTransport,
    "UDP client. Each datagram is one `WSU2` frame around one JSON document."
);
unordered_client!(
    WsRtpClientTransport,
    "RTP client. Each payload is one `WSU2` frame around one JSON document."
);
unordered_client!(
    WsRudpClientTransport,
    "RUDP client. Each datagram is one `WSU2` frame around one JSON document."
);
unordered_client!(
    WsUdpLiteClientTransport,
    "UDP-Lite client. Each datagram is one `WSU2` frame around one JSON document."
);
unordered_client!(
    WsDccpClientTransport,
    "DCCP client. Each datagram is one `WSU2` frame around one JSON document."
);

impl UdpClientTransport {
    /// Bind a UDP socket and connect it to `peer`.
    ///
    /// # Errors
    ///
    /// Binding the local socket failed, or connecting it to `peer` failed.
    pub async fn connect(peer: SocketAddr) -> Result<Self, TransportError> {
        connect_udp(peer, Profile::udp())
            .await
            .map(|shared| Self { shared })
    }
}

impl RtpClientTransport {
    /// Bind a UDP socket and connect it to `peer`.
    ///
    /// # Errors
    ///
    /// Binding the local socket failed, or connecting it to `peer` failed.
    pub async fn connect(peer: SocketAddr) -> Result<Self, TransportError> {
        connect_udp(peer, Profile::rtp())
            .await
            .map(|shared| Self { shared })
    }
}

impl RudpClientTransport {
    /// Bind a UDP socket and connect it to `peer`.
    ///
    /// # Errors
    ///
    /// Binding the local socket failed, or connecting it to `peer` failed.
    pub async fn connect(peer: SocketAddr) -> Result<Self, TransportError> {
        connect_udp(peer, Profile::rudp())
            .await
            .map(|shared| Self { shared })
    }
}

impl WsUdpClientTransport {
    /// Bind a UDP socket and connect it to `peer`.
    ///
    /// # Errors
    ///
    /// Binding the local socket failed, or connecting it to `peer` failed.
    pub async fn connect(peer: SocketAddr) -> Result<Self, TransportError> {
        connect_udp(peer, Profile::ws_udp())
            .await
            .map(|shared| Self { shared })
    }
}

impl WsRtpClientTransport {
    /// Bind a UDP socket and connect it to `peer`.
    ///
    /// # Errors
    ///
    /// Binding the local socket failed, or connecting it to `peer` failed.
    pub async fn connect(peer: SocketAddr) -> Result<Self, TransportError> {
        connect_udp(peer, Profile::ws_rtp())
            .await
            .map(|shared| Self { shared })
    }
}

impl WsRudpClientTransport {
    /// Bind a UDP socket and connect it to `peer`.
    ///
    /// # Errors
    ///
    /// Binding the local socket failed, or connecting it to `peer` failed.
    pub async fn connect(peer: SocketAddr) -> Result<Self, TransportError> {
        connect_udp(peer, Profile::ws_rudp())
            .await
            .map(|shared| Self { shared })
    }
}

impl UdpLiteClientTransport {
    /// Bind a UDP-Lite socket with the default coverage of 8 bytes.
    ///
    /// # Errors
    ///
    /// Returns [`crate::UDP_LITE_UNAVAILABLE`] when the kernel refuses a UDP-Lite socket.
    /// Any other socket error is returned as text.
    pub async fn connect(peer: SocketAddr) -> Result<Self, TransportError> {
        Self::connect_with_config(peer, crate::codec::UdpLiteConfig::default()).await
    }

    /// Bind a UDP-Lite socket and connect it to `peer`.
    ///
    /// # Errors
    ///
    /// Coverage of 1..=7 names the field and does not open a socket. A kernel
    /// that refuses the socket returns [`crate::UDP_LITE_UNAVAILABLE`]. Any other socket
    /// error is returned as text.
    pub async fn connect_with_config(
        peer: SocketAddr,
        config: crate::codec::UdpLiteConfig,
    ) -> Result<Self, TransportError> {
        config.validate()?;
        let socket = io::open_udplite(peer, &config, true).await?;
        Ok(Self {
            shared: Shared::spawn(socket, peer, Profile::udplite()),
        })
    }
}

impl WsUdpLiteClientTransport {
    /// Bind a UDP-Lite socket with the default coverage of 8 bytes.
    ///
    /// # Errors
    ///
    /// Returns [`crate::UDP_LITE_UNAVAILABLE`] when the kernel refuses a UDP-Lite socket.
    /// Any other socket error is returned as text.
    pub async fn connect(peer: SocketAddr) -> Result<Self, TransportError> {
        Self::connect_with_config(peer, crate::codec::UdpLiteConfig::default()).await
    }

    /// Bind a UDP-Lite socket and connect it to `peer`.
    ///
    /// # Errors
    ///
    /// Coverage of 1..=7 names the field and does not open a socket. A kernel
    /// that refuses the socket returns [`crate::UDP_LITE_UNAVAILABLE`]. Any other socket
    /// error is returned as text.
    pub async fn connect_with_config(
        peer: SocketAddr,
        config: crate::codec::UdpLiteConfig,
    ) -> Result<Self, TransportError> {
        config.validate()?;
        let socket = io::open_udplite(peer, &config, true).await?;
        Ok(Self {
            shared: Shared::spawn(socket, peer, Profile::ws_udplite()),
        })
    }
}

impl DccpClientTransport {
    /// Connect a DCCP socket to `peer`.
    ///
    /// # Errors
    ///
    /// Returns [`crate::DCCP_UNAVAILABLE`] when the kernel refuses a DCCP socket.
    /// Any other socket error is returned as text.
    pub async fn connect(peer: SocketAddr) -> Result<Self, TransportError> {
        let socket = io::open_dccp_client(peer).await?;
        Ok(Self {
            shared: Shared::spawn(socket, peer, Profile::dccp()),
        })
    }
}

impl WsDccpClientTransport {
    /// Connect a DCCP socket to `peer`.
    ///
    /// # Errors
    ///
    /// Returns [`crate::DCCP_UNAVAILABLE`] when the kernel refuses a DCCP socket.
    /// Any other socket error is returned as text.
    pub async fn connect(peer: SocketAddr) -> Result<Self, TransportError> {
        let socket = io::open_dccp_client(peer).await?;
        Ok(Self {
            shared: Shared::spawn(socket, peer, Profile::ws_dccp()),
        })
    }
}

async fn connect_udp(peer: SocketAddr, profile: Profile) -> Result<Shared, TransportError> {
    let socket = io::udp_connected(peer).await?;
    Ok(Shared::spawn(socket, peer, profile))
}

/// A bound datagram listener.
pub struct DatagramServer {
    local_addr: SocketAddr,
    stop: CancellationToken,
    task: Option<JoinHandle<()>>,
    sessions: SessionSet,
    deadline: Duration,
}

impl DatagramServer {
    /// Address the listener is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// How long [`Self::shutdown`] waits before it aborts open sessions.
    pub fn set_shutdown_deadline(&mut self, deadline: Duration) {
        self.deadline = deadline;
    }

    /// Stop the listener and wait until its read loop finishes.
    ///
    /// The wait is at most the deadline set on this listener, or five seconds.
    pub async fn shutdown(self) {
        let deadline = self.deadline;
        self.shutdown_within(deadline).await;
    }

    /// [`Self::shutdown`] with `deadline` instead of the stored one.
    pub async fn shutdown_within(mut self, deadline: Duration) {
        let stop = self.stop.clone();
        let task = self.task.take();
        let sessions = self.sessions.clone();
        shutdown_listener(stop, task, &sessions, deadline).await;
    }
}

fn started(
    local_addr: SocketAddr,
    stop: CancellationToken,
    task: JoinHandle<()>,
    sessions: SessionSet,
) -> DatagramServer {
    DatagramServer {
        local_addr,
        stop,
        task: Some(task),
        sessions,
        deadline: SHUTDOWN_DEADLINE,
    }
}

impl Drop for DatagramServer {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// Bind a UDP socket and accept datagrams until [`DatagramServer::shutdown`].
///
/// # Errors
///
/// Binding `addr` failed, or the socket has no local address.
pub async fn serve_udp<P>(
    addr: SocketAddr,
    protocol: Arc<P>,
) -> Result<DatagramServer, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    serve_bound(addr, Profile::udp(), protocol).await
}

/// Bind a UDP socket for RTP and RTCP.
///
/// # Errors
///
/// Binding `addr` failed, or the socket has no local address.
pub async fn serve_rtp<P>(
    addr: SocketAddr,
    protocol: Arc<P>,
) -> Result<DatagramServer, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    serve_bound(addr, Profile::rtp(), protocol).await
}

/// Bind a UDP socket for `RUDP`.
///
/// # Errors
///
/// Binding `addr` failed, or the socket has no local address.
pub async fn serve_rudp<P>(
    addr: SocketAddr,
    protocol: Arc<P>,
) -> Result<DatagramServer, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    serve_bound(addr, Profile::rudp(), protocol).await
}

/// Bind a UDP-Lite socket with the default coverage of 8 bytes.
///
/// # Errors
///
/// Returns [`crate::UDP_LITE_UNAVAILABLE`] when the kernel refuses a UDP-Lite socket.
/// Any other socket error is returned as text.
pub async fn serve_udplite<P>(
    addr: SocketAddr,
    protocol: Arc<P>,
) -> Result<DatagramServer, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    serve_udplite_with_config(addr, crate::codec::UdpLiteConfig::default(), protocol).await
}

/// Bind a UDP-Lite socket.
///
/// # Errors
///
/// Coverage of 1..=7 names the field and does not open a socket. A kernel
/// that refuses the socket returns [`crate::UDP_LITE_UNAVAILABLE`]. Any other socket error
/// is returned as text.
pub async fn serve_udplite_with_config<P>(
    addr: SocketAddr,
    config: crate::codec::UdpLiteConfig,
    protocol: Arc<P>,
) -> Result<DatagramServer, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    config.validate()?;
    let socket = io::open_udplite(addr, &config, false).await?;
    spawn_bound(socket, Profile::udplite(), protocol)
}

/// Listen for DCCP connections.
///
/// # Errors
///
/// Returns [`crate::DCCP_UNAVAILABLE`] when the kernel refuses a DCCP socket.
/// Any other socket error is returned as text.
pub async fn serve_dccp<P>(
    addr: SocketAddr,
    protocol: Arc<P>,
) -> Result<DatagramServer, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    serve_dccp_with(addr, protocol, AcceptHook::empty()).await
}

/// [`serve_dccp`] with an accept hook. The hook runs after the kernel accepts
/// a socket. Outside Linux and Android this still returns [`crate::DCCP_UNAVAILABLE`]
/// before the hook.
///
/// # Errors
///
/// Returns [`crate::DCCP_UNAVAILABLE`] when the kernel refuses a DCCP socket.
pub async fn serve_dccp_with<P>(
    addr: SocketAddr,
    protocol: Arc<P>,
    hook: AcceptHook,
) -> Result<DatagramServer, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    serve_dccp_profile(addr, protocol, Profile::dccp(), hook).await
}

/// Bind a UDP socket. Each datagram is one `WSU2` frame.
///
/// # Errors
///
/// Binding `addr` failed, or the socket has no local address.
pub async fn serve_ws_udp<P>(
    addr: SocketAddr,
    protocol: Arc<P>,
) -> Result<DatagramServer, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    serve_bound(addr, Profile::ws_udp(), protocol).await
}

/// Bind a UDP socket for RTP. Each payload is one `WSU2` frame.
///
/// # Errors
///
/// Binding `addr` failed, or the socket has no local address.
pub async fn serve_ws_rtp<P>(
    addr: SocketAddr,
    protocol: Arc<P>,
) -> Result<DatagramServer, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    serve_bound(addr, Profile::ws_rtp(), protocol).await
}

/// Bind a UDP socket for `RUDP`. Each datagram is one `WSU2` frame.
///
/// # Errors
///
/// Binding `addr` failed, or the socket has no local address.
pub async fn serve_ws_rudp<P>(
    addr: SocketAddr,
    protocol: Arc<P>,
) -> Result<DatagramServer, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    serve_bound(addr, Profile::ws_rudp(), protocol).await
}

/// Bind a UDP-Lite socket. Each datagram is one `WSU2` frame.
///
/// # Errors
///
/// Returns [`crate::UDP_LITE_UNAVAILABLE`] when the kernel refuses a UDP-Lite socket.
/// Any other socket error is returned as text.
pub async fn serve_ws_udplite<P>(
    addr: SocketAddr,
    protocol: Arc<P>,
) -> Result<DatagramServer, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let config = crate::codec::UdpLiteConfig::default();
    config.validate()?;
    let socket = io::open_udplite(addr, &config, false).await?;
    spawn_bound(socket, Profile::ws_udplite(), protocol)
}

/// Listen for DCCP connections. Each datagram is one `WSU2` frame.
///
/// # Errors
///
/// Returns [`crate::DCCP_UNAVAILABLE`] when the kernel refuses a DCCP socket.
/// Any other socket error is returned as text.
pub async fn serve_ws_dccp<P>(
    addr: SocketAddr,
    protocol: Arc<P>,
) -> Result<DatagramServer, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    serve_ws_dccp_with(addr, protocol, AcceptHook::empty()).await
}

/// [`serve_ws_dccp`] with an accept hook. Outside Linux and Android this still
/// returns [`crate::DCCP_UNAVAILABLE`] before the hook.
///
/// # Errors
///
/// Returns [`crate::DCCP_UNAVAILABLE`] when the kernel refuses a DCCP socket.
pub async fn serve_ws_dccp_with<P>(
    addr: SocketAddr,
    protocol: Arc<P>,
    hook: AcceptHook,
) -> Result<DatagramServer, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    serve_dccp_profile(addr, protocol, Profile::ws_dccp(), hook).await
}

async fn serve_bound<P>(
    addr: SocketAddr,
    profile: Profile,
    protocol: Arc<P>,
) -> Result<DatagramServer, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let socket = io::udp_bound(addr).await?;
    spawn_bound(socket, profile, protocol)
}

fn spawn_bound<P>(
    socket: Socket,
    profile: Profile,
    protocol: Arc<P>,
) -> Result<DatagramServer, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let local_addr = socket.local_addr().map_err(io::io_error)?;
    let stop = CancellationToken::new();
    let task_stop = stop.clone();
    let sessions = SessionSet::new();
    let task = tokio::spawn(async move {
        run_bound(Arc::new(socket), profile, protocol, task_stop).await;
    });
    Ok(started(local_addr, stop, task, sessions))
}

async fn serve_dccp_profile<P>(
    addr: SocketAddr,
    protocol: Arc<P>,
    profile: Profile,
    hook: AcceptHook,
) -> Result<DatagramServer, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        serve_dccp_linux(addr, protocol, profile, hook).await
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    {
        let _ = hook;
        let socket = io::open_dccp_listener(addr).await?;
        spawn_bound(socket, profile, protocol)
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
async fn serve_dccp_linux<P>(
    addr: SocketAddr,
    protocol: Arc<P>,
    profile: Profile,
    hook: AcceptHook,
) -> Result<DatagramServer, TransportError>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let listener = io::bind_dccp_listener(addr)?;
    let local_addr = listener.local_addr();
    let stop = CancellationToken::new();
    let task_stop = stop.clone();
    let sessions = SessionSet::new();
    let task_sessions = sessions.clone();
    let task = tokio::spawn(async move {
        accept_dccp(listener, profile, protocol, task_stop, hook, task_sessions).await;
    });
    Ok(started(local_addr, stop, task, sessions))
}

#[cfg(any(target_os = "linux", target_os = "android"))]
async fn accept_dccp<P>(
    listener: io::Listener,
    profile: Profile,
    protocol: Arc<P>,
    stop: CancellationToken,
    hook: AcceptHook,
    sessions: SessionSet,
) where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let mut tasks = Vec::new();
    loop {
        tasks.retain(|task: &JoinHandle<()>| !task.is_finished());
        let accepted = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            accepted = listener.accept() => accepted,
        };
        let Ok(socket) = accepted else {
            break;
        };
        let lease = match hook.lease() {
            Ok(lease) => lease,
            Err(_) => {
                drop(socket);
                continue;
            }
        };
        let protocol = Arc::clone(&protocol);
        let stop = stop.clone();
        tasks.push(spawn_session(&sessions, async move {
            let _lease = lease;
            run_bound(Arc::new(socket), profile, protocol, stop).await;
        }));
    }
    for task in tasks {
        let _ = task.await;
    }
}

fn send_message(inner: &Arc<ClientInner>, message: Bytes) -> ClientTransportFuture<'_> {
    let inner = Arc::clone(inner);
    Box::pin(async move {
        match classify_outbound(&message) {
            Outbound::Notify => {
                send_document(&inner.reply(), &message).await?;
                Ok(None)
            }
            Outbound::Batch => {
                let (tx, rx) = oneshot::channel();
                {
                    let mut slot = lock_batch(&inner.batch);
                    if slot.is_some() {
                        return Err(TransportError::new("a batch is already in flight"));
                    }
                    *slot = Some(tx);
                }
                let mut hold = BatchHold::arm(Arc::clone(&inner.batch));
                if let Err(error) = send_document(&inner.reply(), &message).await {
                    return Err(error);
                }
                match rx.await {
                    Ok(result) => {
                        hold.disarm();
                        result
                    }
                    Err(_) => {
                        hold.disarm();
                        Err(TransportError::new("connection closed"))
                    }
                }
            }
            Outbound::Call(id) => {
                let (tx, rx) = oneshot::channel();
                {
                    let mut slots = inner.pending.lock().await;
                    if slots.contains_key(&id) {
                        return Err(TransportError::new("duplicate id"));
                    }
                    slots.insert(id.clone(), Slot::Unary(Some(tx)));
                }
                inner.reorder.lock().await.reset(&id);
                if let Err(error) = send_document(&inner.reply(), &message).await {
                    inner.pending.lock().await.remove(&id);
                    inner.reorder.lock().await.drop_id(&id);
                    return Err(error);
                }
                match rx.await {
                    Ok(result) => result,
                    Err(_) => Err(TransportError::new("connection closed")),
                }
            }
        }
    })
}

fn open_message(
    inner: &Arc<ClientInner>,
    message: Bytes,
    cancel: CancellationToken,
    buffer: usize,
) -> ExchangeFuture<'_> {
    let inner = Arc::clone(inner);
    Box::pin(async move {
        let Some(id) = reorder::document_id(&message) else {
            return Err(TransportError::new("exchange has no id"));
        };
        let (tx, rx) = mpsc::channel(buffer.max(1));
        let watch_stop = CancellationToken::new();
        {
            let mut slots = inner.pending.lock().await;
            if slots.contains_key(&id) {
                return Err(TransportError::new("duplicate id"));
            }
            slots.insert(
                id.clone(),
                Slot::Frames {
                    tx,
                    cancel: cancel.clone(),
                    _watch: Watch {
                        token: watch_stop.clone(),
                    },
                },
            );
        }
        inner.reorder.lock().await.reset(&id);
        let watch_inner = Arc::clone(&inner);
        let watch_id = id.clone();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = watch_stop.cancelled() => {}
                _ = cancel.cancelled() => {
                    watch_inner.reorder.lock().await.drop_id(&watch_id);
                    watch_inner.pending.lock().await.remove(&watch_id);
                }
            }
        });
        if let Err(error) = send_document(&inner.reply(), &message).await {
            inner.pending.lock().await.remove(&id);
            inner.reorder.lock().await.drop_id(&id);
            return Err(error);
        }
        Ok(rx)
    })
}

enum Slot {
    Unary(Option<oneshot::Sender<Result<Option<Bytes>, TransportError>>>),
    Frames {
        tx: mpsc::Sender<Result<Bytes, TransportError>>,
        cancel: CancellationToken,
        /// Dropping the slot cancels the task that waits on the call token.
        _watch: Watch,
    },
}

struct Watch {
    token: CancellationToken,
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.token.cancel();
    }
}

enum Taken {
    Missing,
    Drop,
    Unary(Option<oneshot::Sender<Result<Option<Bytes>, TransportError>>>),
    Frames(mpsc::Sender<Result<Bytes, TransportError>>),
}

async fn client_read_loop(socket: Arc<Socket>, inner: Arc<ClientInner>, stop: CancellationToken) {
    let mut seen = Seen::default();
    let mut packets = PacketOrder::new(packet_origin(inner.profile.wire));
    loop {
        let received = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            received = socket.recv() => received,
        };
        let Ok((bytes, _peer)) = received else {
            break;
        };
        if !on_client_datagram(&inner, &mut seen, &mut packets, &bytes).await {
            break;
        }
    }
    for gap in packets.give_up() {
        route_document(gap, &inner.pending, &inner.batch, &inner.observer).await;
    }
    fail_all(&inner.pending, &inner.batch).await;
    clear_pong(&inner.pong);
    stop.cancel();
}

async fn on_client_datagram(
    inner: &ClientInner,
    seen: &mut Seen,
    packets: &mut PacketOrder,
    bytes: &[u8],
) -> bool {
    if bytes.is_empty() {
        return true;
    }
    let Ok(inbound) = decode_packet(inner.profile.wire, bytes) else {
        return true;
    };
    let reply = inner.reply();
    match inbound.kind {
        KIND_ACK => true,
        KIND_PONG => {
            if let Some(sender) = clear_pong(&inner.pong) {
                let _ = sender.send(());
            }
            true
        }
        KIND_PING => {
            let Some(id) = inbound.id else {
                return true;
            };
            if !seen.remember(id) {
                return true;
            }
            send_signal(&reply, KIND_PONG, id).await
        }
        kind if accepts_document(inner.profile, Side::Client, kind) => {
            if let Some(id) = inbound.id {
                if !seen.remember(id) {
                    return true;
                }
                if !send_signal(&reply, KIND_ACK, id).await {
                    return false;
                }
            }
            match decode_app(inner.profile.wrap, &inbound.payload) {
                Ok(crate::codec::App::Document(document)) => {
                    deliver_ordered(inner, packets, inbound.order, Some(document)).await;
                    true
                }
                Ok(crate::codec::App::Ping(payload)) => {
                    deliver_ordered(inner, packets, inbound.order, None).await;
                    send_wrapped_pong(&reply, &payload).await
                }
                Ok(crate::codec::App::Pong) => {
                    deliver_ordered(inner, packets, inbound.order, None).await;
                    if let Some(sender) = clear_pong(&inner.pong) {
                        let _ = sender.send(());
                    }
                    true
                }
                Ok(crate::codec::App::Close) => false,
                Err(_) => true,
            }
        }
        _ => true,
    }
}

async fn run_bound<P>(
    socket: Arc<Socket>,
    profile: Profile,
    protocol: Arc<P>,
    stop: CancellationToken,
) where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let (outgoing, incoming) = mpsc::channel(STREAM_BUFFER);
    let writer_stop = stop.clone();
    let writer_socket = Arc::clone(&socket);
    let writer = tokio::spawn(async move {
        write_loop(writer_socket, incoming, writer_stop).await;
    });
    let mut writer = AbortOnDrop(writer);
    let mut book = PeerBook {
        protocol: Arc::clone(&protocol),
        peers: HashMap::new(),
    };
    let mut next_id = 1_u64;
    loop {
        let idle_at = earliest_raw_idle(&book, profile);
        let received = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            received = socket.recv() => received,
            _ = raw_idle_wait(idle_at), if idle_at.is_some() => {
                release_idle_raw_peers(&mut book, profile);
                continue;
            }
        };
        let Ok((bytes, peer)) = received else {
            break;
        };
        if bytes.is_empty() {
            continue;
        }
        let Ok(inbound) = decode_packet(profile.wire, &bytes) else {
            continue;
        };
        let Some(prepared) = prepare(&mut book.peers, peer, profile, &mut next_id, inbound) else {
            note_raw_datagram(&mut book.peers, peer, profile);
            continue;
        };
        let peer_ids = book.peers.get(&peer).map(|state| Arc::clone(&state.ids));
        if prepared.close_session {
            if let Some(state) = book.peers.get_mut(&peer) {
                state.finish(protocol.as_ref());
            }
        }
        if prepared.remove {
            book.peers.remove(&peer);
        }
        let mut notify = None;
        if let Some(context) = prepared.open.clone() {
            match protocol.try_admit() {
                Some(permit) => {
                    protocol.session_opened(&context);
                    let (tx, rx) = mpsc::channel(STREAM_BUFFER);
                    protocol.bind_notify(&context, tx);
                    notify = Some(rx);
                    if let Some(state) = book.peers.get_mut(&peer) {
                        state.permit = Some(permit);
                    }
                }
                None => {
                    book.peers.remove(&peer);
                    continue;
                }
            }
        }
        note_raw_datagram(&mut book.peers, peer, profile);
        let reply = Reply {
            outgoing: outgoing.clone(),
            ids: peer_ids.unwrap_or_else(|| Arc::new(PacketIds::new())),
            profile,
            side: Side::Server,
            peer,
        };
        if let Some(mut incoming) = notify {
            let reply = reply.clone();
            tokio::spawn(async move {
                while let Some(document) = incoming.recv().await {
                    if send_document(&reply, &document).await.is_err() {
                        break;
                    }
                }
            });
        }
        if let Some(id) = prepared.ack {
            if !send_signal(&reply, KIND_ACK, id).await {
                break;
            }
        }
        if let Some(id) = prepared.codec_pong {
            if !send_signal(&reply, KIND_PONG, id).await {
                break;
            }
        }
        if let Some(payload) = &prepared.wsu2_pong {
            if !send_wrapped_pong(&reply, payload).await {
                break;
            }
        }
        for document in prepared.documents {
            let protocol = Arc::clone(&protocol);
            let context = prepared.context.clone();
            let reply = reply.clone();
            tokio::spawn(async move {
                drive_request(protocol, document, context, reply).await;
            });
        }
    }
    drop(book);
    stop.cancel();
    let _ = (&mut writer.0).await;
}

struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct PeerBook<P: JsonRpcProtocol> {
    protocol: Arc<P>,
    peers: HashMap<SocketAddr, PeerState>,
}

impl<P: JsonRpcProtocol> Drop for PeerBook<P> {
    fn drop(&mut self) {
        for state in self.peers.values_mut() {
            state.finish(self.protocol.as_ref());
        }
    }
}

struct PeerState {
    seen: Seen,
    reorder: Reorder,
    packets: PacketOrder,
    ids: Arc<PacketIds>,
    context: TransportContext,
    announced: bool,
    closed: bool,
    permit: Option<AssociationPermit>,
    seen_at: tokio::time::Instant,
}

impl PeerState {
    fn new(profile: Profile, id: u64) -> Self {
        Self {
            seen: Seen::default(),
            reorder: Reorder::default(),
            packets: PacketOrder::new(packet_origin(profile.wire)),
            ids: Arc::new(PacketIds::new()),
            context: TransportContext {
                transport: profile.name.to_owned(),
                connection_id: format!("{}-{id}", profile.name),
            },
            announced: false,
            closed: false,
            permit: None,
            seen_at: tokio::time::Instant::now(),
        }
    }

    fn finish(&mut self, protocol: &impl JsonRpcProtocol) {
        if self.announced && !self.closed {
            self.closed = true;
            protocol.session_closed(&self.context);
            self.permit.take();
        }
    }
}

struct Prepared {
    open: Option<TransportContext>,
    context: TransportContext,
    ack: Option<u64>,
    codec_pong: Option<u64>,
    wsu2_pong: Option<Vec<u8>>,
    documents: Vec<Vec<u8>>,
    close_session: bool,
    remove: bool,
}

fn prepare(
    peers: &mut HashMap<SocketAddr, PeerState>,
    peer: SocketAddr,
    profile: Profile,
    next_id: &mut u64,
    inbound: crate::codec::Inbound,
) -> Option<Prepared> {
    let interesting =
        inbound.kind == KIND_PING || accepts_document(profile, Side::Server, inbound.kind);
    if !interesting {
        return None;
    }
    let state = peer_slot(peers, peer, profile, next_id)?;
    if let Some(id) = inbound.id {
        if !state.seen.remember(id) {
            return None;
        }
    }
    if inbound.kind == KIND_PING {
        let context = state.context.clone();
        return Some(Prepared {
            open: None,
            context,
            ack: None,
            codec_pong: inbound.id,
            wsu2_pong: None,
            documents: Vec::new(),
            close_session: false,
            remove: false,
        });
    }
    let context = state.context.clone();
    let ack = inbound.id.filter(|_| profile.wire != Wire::Dccp);
    match decode_app(profile.wrap, &inbound.payload) {
        Ok(crate::codec::App::Document(document)) => {
            release_peer(state, context, ack, inbound.order, Some(document), None)
        }
        Ok(crate::codec::App::Ping(payload)) => {
            release_peer(state, context, ack, inbound.order, None, Some(payload))
        }
        Ok(crate::codec::App::Pong) => release_peer(state, context, ack, inbound.order, None, None),
        Ok(crate::codec::App::Close) => {
            let close_session = state.announced;
            Some(Prepared {
                open: None,
                context,
                ack,
                codec_pong: None,
                wsu2_pong: None,
                documents: Vec::new(),
                close_session,
                remove: true,
            })
        }
        Err(_) => Some(Prepared {
            open: None,
            context,
            ack,
            codec_pong: None,
            wsu2_pong: None,
            documents: Vec::new(),
            close_session: false,
            remove: false,
        }),
    }
}

fn peer_slot<'a>(
    peers: &'a mut HashMap<SocketAddr, PeerState>,
    peer: SocketAddr,
    profile: Profile,
    next_id: &mut u64,
) -> Option<&'a mut PeerState> {
    if !peers.contains_key(&peer) {
        let id = *next_id;
        *next_id = next_id.saturating_add(1);
        peers.insert(peer, PeerState::new(profile, id));
    }
    peers.get_mut(&peer)
}

fn release_peer(
    state: &mut PeerState,
    context: TransportContext,
    ack: Option<u64>,
    order: Option<u64>,
    body: Option<Vec<u8>>,
    wsu2_pong: Option<Vec<u8>>,
) -> Option<Prepared> {
    let mut documents = Vec::new();
    for document in state.packets.push(order, body) {
        documents.extend(state.reorder.push(document));
    }
    let open = if documents.is_empty() {
        None
    } else {
        take_open(state)
    };
    Some(Prepared {
        open,
        context,
        ack,
        codec_pong: None,
        wsu2_pong,
        documents,
        close_session: false,
        remove: false,
    })
}

fn packet_origin(wire: Wire) -> Option<u64> {
    match wire {
        Wire::Udp => Some(1),
        Wire::Rudp | Wire::Rtp => Some(0),
        Wire::Dccp => None,
    }
}

async fn deliver_ordered(
    inner: &ClientInner,
    packets: &mut PacketOrder,
    order: Option<u64>,
    body: Option<Vec<u8>>,
) {
    let ready = packets.push(order, body);
    if ready.is_empty() {
        return;
    }
    let mut frames = Vec::new();
    {
        let mut reorder = inner.reorder.lock().await;
        for document in ready {
            frames.extend(reorder.push(document));
        }
    }
    for frame in frames {
        route_document(frame, &inner.pending, &inner.batch, &inner.observer).await;
    }
}

fn earliest_raw_idle<P: JsonRpcProtocol>(
    book: &PeerBook<P>,
    profile: Profile,
) -> Option<tokio::time::Instant> {
    if profile.wrap != Wrap::Raw {
        return None;
    }
    book.peers
        .values()
        .filter_map(|state| {
            if state.permit.is_some() {
                Some(state.seen_at + RAW_PEER_IDLE)
            } else {
                None
            }
        })
        .min()
}

async fn raw_idle_wait(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

fn release_idle_raw_peers<P: JsonRpcProtocol>(book: &mut PeerBook<P>, profile: Profile) {
    if profile.wrap != Wrap::Raw {
        return;
    }
    let now = tokio::time::Instant::now();
    let due: Vec<SocketAddr> = book
        .peers
        .iter()
        .filter(|(_, state)| state.permit.is_some() && now >= state.seen_at + RAW_PEER_IDLE)
        .map(|(addr, _)| *addr)
        .collect();
    let protocol = Arc::clone(&book.protocol);
    for addr in due {
        if let Some(mut state) = book.peers.remove(&addr) {
            state.finish(protocol.as_ref());
        }
    }
}

fn note_raw_datagram(
    peers: &mut HashMap<SocketAddr, PeerState>,
    peer: SocketAddr,
    profile: Profile,
) {
    if profile.wrap != Wrap::Raw {
        return;
    }
    let Some(state) = peers.get_mut(&peer) else {
        return;
    };
    if state.permit.is_some() {
        state.seen_at = tokio::time::Instant::now();
    }
}

fn take_open(state: &mut PeerState) -> Option<TransportContext> {
    if state.announced {
        None
    } else {
        state.announced = true;
        Some(state.context.clone())
    }
}

fn accepts_document(profile: Profile, side: Side, kind: u8) -> bool {
    if profile.wire == Wire::Dccp {
        return kind == KIND_REQUEST;
    }
    match side {
        Side::Server => kind == KIND_REQUEST,
        Side::Client => kind == KIND_RESPONSE,
    }
}

async fn drive_request<P>(
    protocol: Arc<P>,
    request: Vec<u8>,
    context: TransportContext,
    reply: Reply,
) where
    P: SessionProtocol,
{
    let (egress, mut frames) = Egress::channel(STREAM_BUFFER);
    let handling = protocol.on_message(&request, &egress, &context);
    tokio::pin!(handling);
    let mut frames_open = true;
    let mut peer_gone = false;
    loop {
        tokio::select! {
            biased;
            frame = frames.recv(), if frames_open => {
                match frame {
                    Some(frame) => {
                        if !peer_gone && !forward(&reply, &frame).await {
                            peer_gone = true;
                            egress.cancel();
                        }
                    }
                    None => frames_open = false,
                }
            }
            result = &mut handling => {
                while let Ok(frame) = frames.try_recv() {
                    if peer_gone {
                        continue;
                    }
                    if !forward(&reply, &frame).await {
                        peer_gone = true;
                        egress.cancel();
                    }
                }
                if !peer_gone
                    && let Ok(Some(body)) = result
                    && !forward(&reply, &body).await
                {
                    egress.cancel();
                }
                break;
            }
        }
    }
}

async fn forward(reply: &Reply, frame: &[u8]) -> bool {
    send_document(reply, frame).await.is_ok()
}

async fn route_document(
    document: Vec<u8>,
    pending: &Mutex<HashMap<RpcId, Slot>>,
    batch: &BatchSlot,
    observer: &SyncMutex<Option<SessionObserver>>,
) {
    match classify_incoming(&document) {
        Incoming::BatchDocument => {
            if let Some(tx) = take_batch(batch) {
                let _ = tx.send(Ok(Some(Bytes::from(document))));
            }
            return;
        }
        Incoming::Notify => {
            let call = match observer.lock() {
                Ok(guard) => guard.clone(),
                Err(poison) => poison.into_inner().clone(),
            };
            if let Some(call) = call {
                call.observe(Bytes::from(document)).await;
            }
            return;
        }
        Incoming::Call(id) => {
            deliver_call(document, id, pending).await;
        }
    }
}

async fn deliver_call(document: Vec<u8>, id: RpcId, pending: &Mutex<HashMap<RpcId, Slot>>) {
    let terminal = reorder::is_terminal(&document);
    let mut slots = pending.lock().await;
    let taken = match slots.get_mut(&id) {
        None => Taken::Missing,
        Some(Slot::Unary(tx)) => Taken::Unary(tx.take()),
        Some(Slot::Frames { cancel, .. }) if cancel.is_cancelled() => Taken::Drop,
        Some(Slot::Frames { tx, .. }) => Taken::Frames(tx.clone()),
    };
    if matches!(taken, Taken::Drop | Taken::Unary(_)) {
        slots.remove(&id);
    }
    drop(slots);
    match taken {
        Taken::Unary(Some(tx)) => {
            let _ = tx.send(Ok(Some(Bytes::from(document))));
        }
        Taken::Frames(tx) => {
            let failed = tx.send(Ok(Bytes::from(document))).await.is_err();
            if failed || terminal {
                pending.lock().await.remove(&id);
            }
        }
        Taken::Missing | Taken::Drop | Taken::Unary(None) => {}
    }
}

async fn fail_all(pending: &Mutex<HashMap<RpcId, Slot>>, batch: &BatchSlot) {
    let mut slots = pending.lock().await;
    let error = TransportError::new("connection closed");
    for (_, slot) in slots.drain() {
        match slot {
            Slot::Unary(Some(tx)) => {
                let _ = tx.send(Err(error.clone()));
            }
            Slot::Frames { tx, .. } => {
                let _ = tx.try_send(Err(error.clone()));
            }
            Slot::Unary(None) => {}
        }
    }
    drop(slots);
    if let Some(tx) = take_batch(batch) {
        let _ = tx.send(Err(error));
    }
}

enum Incoming {
    BatchDocument,
    Call(RpcId),
    Notify,
}

enum Outbound {
    Batch,
    Call(RpcId),
    Notify,
}

fn classify_incoming(bytes: &[u8]) -> Incoming {
    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return Incoming::Notify;
    };
    if value.is_array() {
        return Incoming::BatchDocument;
    }
    if let Some(id) = value.get("id") {
        if id.is_null() {
            return Incoming::BatchDocument;
        }
        if let Ok(id) = serde_json::from_value(id.clone()) {
            return Incoming::Call(id);
        }
        return Incoming::Notify;
    }
    if let Some(id) = value.pointer("/stream/id")
        && !id.is_null()
        && let Ok(id) = serde_json::from_value(id.clone())
    {
        return Incoming::Call(id);
    }
    Incoming::Notify
}

fn classify_outbound(bytes: &[u8]) -> Outbound {
    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return Outbound::Notify;
    };
    if let Some(items) = value.as_array() {
        if items.iter().any(|item| item.get("id").is_some()) {
            return Outbound::Batch;
        }
        return Outbound::Notify;
    }
    match classify_incoming(bytes) {
        Incoming::Call(id) => Outbound::Call(id),
        Incoming::BatchDocument | Incoming::Notify => Outbound::Notify,
    }
}

fn lock_batch(slot: &BatchSlot) -> std::sync::MutexGuard<'_, Option<BatchWaiter>> {
    match slot.lock() {
        Ok(guard) => guard,
        Err(poison) => poison.into_inner(),
    }
}

fn take_batch(slot: &BatchSlot) -> Option<BatchWaiter> {
    lock_batch(slot).take()
}

struct BatchHold {
    slot: Arc<BatchSlot>,
    armed: bool,
}

impl BatchHold {
    fn arm(slot: Arc<BatchSlot>) -> Self {
        Self { slot, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for BatchHold {
    fn drop(&mut self) {
        if self.armed {
            take_batch(&self.slot);
        }
    }
}

async fn write_loop(
    socket: Arc<Socket>,
    mut incoming: mpsc::Receiver<Datagram>,
    stop: CancellationToken,
) {
    loop {
        let packet = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            packet = incoming.recv() => packet,
        };
        let Some(packet) = packet else {
            break;
        };
        if socket.send(packet.peer, &packet.bytes).await.is_err() {
            break;
        }
    }
    stop.cancel();
}

async fn send_document(reply: &Reply, document: &[u8]) -> Result<(), TransportError> {
    let bytes = encode_json(reply, document)?;
    reply
        .outgoing
        .send(Datagram {
            peer: reply.peer,
            bytes,
        })
        .await
        .map_err(|_| TransportError::new("connection closed"))
}

fn supports_datagram_ping(profile: Profile) -> bool {
    !(profile.wire == Wire::Dccp && profile.wrap == Wrap::Raw)
}

async fn client_ping(inner: &ClientInner) -> Result<(), TransportError> {
    if !supports_datagram_ping(inner.profile) {
        return Err(TransportError::new("transport ping is not available"));
    }
    let (tx, rx) = oneshot::channel();
    {
        let mut guard = match inner.pong.lock() {
            Ok(guard) => guard,
            Err(poison) => poison.into_inner(),
        };
        if guard.is_some() {
            return Err(TransportError::new("transport ping is already waiting"));
        }
        *guard = Some(tx);
    }
    let _installed = PongGuard::arm(Arc::clone(&inner.pong));
    let reply = inner.reply();
    let sent = if inner.profile.wrap == Wrap::Wsu2 {
        send_wrapped_ping(&reply).await
    } else {
        let (packet_id, _) = inner.ids.next();
        send_signal(&reply, KIND_PING, packet_id).await
    };
    if !sent {
        return Err(TransportError::new("connection closed"));
    }
    match rx.await {
        Ok(()) => Ok(()),
        Err(_) => Err(TransportError::new("connection closed")),
    }
}

fn clear_pong(pong: &SyncMutex<Option<oneshot::Sender<()>>>) -> Option<oneshot::Sender<()>> {
    match pong.lock() {
        Ok(mut guard) => guard.take(),
        Err(poison) => poison.into_inner().take(),
    }
}

struct PongGuard {
    slot: Arc<SyncMutex<Option<oneshot::Sender<()>>>>,
}

impl PongGuard {
    fn arm(slot: Arc<SyncMutex<Option<oneshot::Sender<()>>>>) -> Self {
        Self { slot }
    }
}

impl Drop for PongGuard {
    fn drop(&mut self) {
        clear_pong(&self.slot);
    }
}

async fn send_signal(reply: &Reply, kind: u8, packet_id: u64) -> bool {
    if reply.profile.wire == Wire::Dccp {
        return true;
    }
    let Ok(bytes) = encode_packet(reply.profile.wire, kind, packet_id, 0, SSRC, &[]) else {
        return false;
    };
    reply
        .outgoing
        .send(Datagram {
            peer: reply.peer,
            bytes,
        })
        .await
        .is_ok()
}

async fn send_wrapped_ping(reply: &Reply) -> bool {
    let Ok(frame) = encode_wsu2_ping(b"#json-rpc-control-ping") else {
        return false;
    };
    let Ok(bytes) = encode_data(reply, &frame) else {
        return false;
    };
    reply
        .outgoing
        .send(Datagram {
            peer: reply.peer,
            bytes,
        })
        .await
        .is_ok()
}

async fn send_wrapped_pong(reply: &Reply, payload: &[u8]) -> bool {
    let Ok(frame) = encode_wsu2_pong(payload) else {
        return true;
    };
    let Ok(bytes) = encode_data(reply, &frame) else {
        return true;
    };
    reply
        .outgoing
        .send(Datagram {
            peer: reply.peer,
            bytes,
        })
        .await
        .is_ok()
}

fn encode_json(reply: &Reply, document: &[u8]) -> Result<Vec<u8>, TransportError> {
    let payload = match reply.profile.wrap {
        Wrap::Raw => document.to_vec(),
        Wrap::Wsu2 => encode_wsu2_document(document)?,
    };
    encode_data(reply, &payload)
}

fn encode_data(reply: &Reply, payload: &[u8]) -> Result<Vec<u8>, TransportError> {
    let kind = match reply.side {
        Side::Client => KIND_REQUEST,
        Side::Server => KIND_RESPONSE,
    };
    let (packet_id, sequence) = reply.ids.next();
    encode_packet(reply.profile.wire, kind, packet_id, sequence, SSRC, payload)
}

#[cfg(test)]
mod tests {
    use std::{future::Future, time::Duration};

    use bytes::Bytes;
    use json_rpc_transport::{
        CancellationToken, MessageFlow, ProtocolFuture, RpcClientTransport, SessionFuture,
        TransportError,
    };
    use serde_json::json;
    use tokio::{net::UdpSocket, sync::Semaphore};

    use super::{PacketOrder, Profile, SSRC, *};
    use crate::codec::{
        App, KIND_ACK, KIND_REQUEST, KIND_RESPONSE, UdpLiteConfig, Wire, Wrap, decode_app,
        decode_packet, encode_packet, encode_wsu2_document,
    };
    use crate::reorder;

    #[test]
    fn raw_dccp_has_no_transport_ping() {
        assert!(!supports_datagram_ping(Profile::dccp()));
        assert!(supports_datagram_ping(Profile::udp()));
        assert!(supports_datagram_ping(Profile::rtp()));
        assert!(supports_datagram_ping(Profile::rudp()));
        assert!(supports_datagram_ping(Profile::udplite()));
        assert!(supports_datagram_ping(Profile::ws_dccp()));
        assert!(supports_datagram_ping(Profile::ws_udp()));
    }

    #[test]
    fn dialect_three_stream_is_not_rewritten_to_unsupported() {
        let request = br#"{"jsonrpc":"3.0","method":"logs","id":7,"options":{"stream":true}}"#;
        let mut packets = PacketOrder::new(Some(1));
        assert!(packets.push(Some(2), Some(request.to_vec())).is_empty());
        let ready = packets.push(Some(1), Some(request.to_vec()));
        assert_eq!(ready.len(), 2);
        for frame in &ready {
            let value: serde_json::Value = serde_json::from_slice(frame).unwrap();
            assert_eq!(value["jsonrpc"], "3.0");
            assert_eq!(value["method"], "logs");
            assert_eq!(value["id"], 7);
            assert!(value.get("error").is_none());
        }
    }

    #[tokio::test]
    async fn udp_lite_coverage_fails_before_the_socket() {
        let peer = "127.0.0.1:9".parse().unwrap();
        let error = must_err(
            UdpLiteClientTransport::connect_with_config(
                peer,
                UdpLiteConfig {
                    send_checksum_coverage: 7,
                    recv_checksum_coverage: 8,
                },
            )
            .await,
        );
        assert_eq!(
            error.to_string(),
            "UDP-Lite send_checksum_coverage must be 0 (full coverage) or at least 8 bytes"
        );
    }

    fn must_err<T, E>(result: Result<T, E>) -> E {
        match result {
            Ok(_) => panic!("expected an error"),
            Err(error) => error,
        }
    }

    #[tokio::test]
    async fn seq_one_arrives_before_seq_zero_on_the_socket() {
        reorders(Profile::udp(), UdpClientTransport::connect).await;
        reorders(Profile::rtp(), RtpClientTransport::connect).await;
        reorders(Profile::rudp(), RudpClientTransport::connect).await;
        reorders(Profile::ws_udp(), WsUdpClientTransport::connect).await;
        reorders(Profile::ws_rtp(), WsRtpClientTransport::connect).await;
        reorders(Profile::ws_rudp(), WsRudpClientTransport::connect).await;
    }

    async fn reorders<T, F, Fut>(profile: Profile, connect: F)
    where
        T: RpcClientTransport,
        F: FnOnce(SocketAddr) -> Fut,
        Fut: Future<Output = Result<T, TransportError>>,
    {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer = socket.local_addr().unwrap();
        let client = connect(peer).await.unwrap();
        assert_eq!(client.message_flow(), MessageFlow::UnorderedDuplex);
        let request = serde_json::to_vec(&json!({
            "jsonrpc": "4.0",
            "method": "logs",
            "id": 1,
            "options": { "stream": true }
        }))
        .unwrap();
        let task = tokio::spawn(peer_reorders(socket, profile, request.clone()));
        let mut frames = tokio::time::timeout(
            Duration::from_secs(2),
            client.open_exchange(Bytes::from(request), CancellationToken::new(), 8),
        )
        .await
        .expect("open_exchange")
        .unwrap();
        for (seq, data) in [(0_u64, Some("a")), (1, Some("b")), (2, None)] {
            let frame = tokio::time::timeout(Duration::from_secs(2), frames.recv())
                .await
                .expect("frame")
                .expect("frame closed")
                .unwrap();
            assert_eq!(reorder::document_seq(&frame), Some(seq));
            let value: serde_json::Value = serde_json::from_slice(&frame).unwrap();
            if let Some(data) = data {
                assert_eq!(value["stream"]["data"], data);
            } else {
                assert_eq!(value["result"], "done");
            }
        }
        task.await.unwrap();
    }

    async fn peer_reorders(socket: UdpSocket, profile: Profile, request: Vec<u8>) {
        let mut buf = vec![0_u8; 2048];
        let (n, addr) = tokio::time::timeout(Duration::from_secs(2), socket.recv_from(&mut buf))
            .await
            .expect("request")
            .unwrap();
        if profile.wire == Wire::Udp && profile.wrap == Wrap::Raw {
            let inbound = decode_packet(Wire::Udp, &buf[..n]).unwrap();
            assert_eq!(inbound.payload, request);
            assert!(!inbound.payload.contains(&b'\n'));
        }
        let bodies = [
            serde_json::to_vec(&json!({
                "jsonrpc": "4.0",
                "stream": { "id": 1, "seq": 1, "data": "b" }
            }))
            .unwrap(),
            serde_json::to_vec(&json!({
                "jsonrpc": "4.0",
                "stream": { "id": 1, "seq": 0, "data": "a" }
            }))
            .unwrap(),
            serde_json::to_vec(&json!({
                "jsonrpc": "4.0",
                "stream": { "id": 1, "seq": 2 },
                "result": "done"
            }))
            .unwrap(),
        ];
        for (index, body) in bodies.iter().enumerate() {
            let payload = match profile.wrap {
                Wrap::Raw => body.clone(),
                Wrap::Wsu2 => encode_wsu2_document(body).unwrap(),
            };
            let packet = encode_packet(
                profile.wire,
                KIND_RESPONSE,
                (index as u64) + 1,
                index as u32,
                SSRC,
                &payload,
            )
            .unwrap();
            socket.send_to(&packet, addr).await.unwrap();
        }
        if matches!(profile.wire, Wire::Udp | Wire::Rtp) {
            let mut ack = [0_u8; 64];
            let (n, _) = tokio::time::timeout(Duration::from_secs(2), socket.recv_from(&mut ack))
                .await
                .expect("transport ack")
                .unwrap();
            assert!(!ack[..n].contains(&b'{'));
            if profile.wire == Wire::Udp {
                assert_eq!(n, 20);
                assert_eq!(ack[5], KIND_ACK);
            } else {
                assert_eq!(n, 56);
                assert_eq!(ack[1], 201);
                assert_eq!(ack[9], 202);
            }
        }
    }

    #[tokio::test]
    async fn an_array_fills_the_batch_slot_and_skips_the_observer() {
        let pending = Mutex::new(HashMap::new());
        let batch = BatchSlot::new(None);
        let (tx, rx) = oneshot::channel();
        *lock_batch(&batch) = Some(tx);
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        let observer = std::sync::Mutex::new(Some(SessionObserver::new(move |bytes| {
            let log = Arc::clone(&log);
            async move {
                log.lock().expect("log").push(bytes);
            }
        })));
        let array = br#"[{"jsonrpc":"2.0","result":"a","id":1}]"#.to_vec();
        route_document(array.clone(), &pending, &batch, &observer).await;
        let got = rx.await.unwrap().unwrap().unwrap();
        assert_eq!(got.as_ref(), array.as_slice());
        assert!(seen.lock().expect("log").is_empty());

        let pending = Mutex::new(HashMap::new());
        let batch = BatchSlot::new(None);
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        let observer = std::sync::Mutex::new(Some(SessionObserver::new(move |bytes| {
            let log = Arc::clone(&log);
            async move {
                log.lock().expect("log").push(bytes);
            }
        })));
        route_document(array, &pending, &batch, &observer).await;
        assert!(seen.lock().expect("log").is_empty());

        let document = br#"{"jsonrpc":"2.0","method":"note"}"#.to_vec();
        route_document(document.clone(), &pending, &batch, &observer).await;
        assert_eq!(seen.lock().expect("log")[0].as_ref(), document.as_slice());
    }

    /// One semaphore permit. `AssociationPermit::hold` drops it with the permit.
    struct SlotGate {
        slots: Arc<Semaphore>,
        opened: std::sync::Mutex<Vec<String>>,
        closed: std::sync::Mutex<Vec<String>>,
        driven: std::sync::Mutex<Vec<Vec<u8>>>,
    }

    impl SessionProtocol for SlotGate {
        fn on_message<'a>(
            &'a self,
            input: &'a [u8],
            _egress: &'a Egress,
            _context: &'a TransportContext,
        ) -> SessionFuture<'a> {
            self.driven
                .lock()
                .expect("driven")
                .push(input.to_vec());
            Box::pin(async { Ok(None) })
        }
    }

    impl JsonRpcProtocol for SlotGate {
        fn handle_message<'a>(&'a self, _input: &'a [u8]) -> ProtocolFuture<'a> {
            Box::pin(async { None })
        }

        fn try_admit(&self) -> Option<AssociationPermit> {
            match Arc::clone(&self.slots).try_acquire_owned() {
                Ok(permit) => Some(AssociationPermit::hold(permit)),
                Err(_) => None,
            }
        }

        fn session_opened(&self, context: &TransportContext) {
            self.opened
                .lock()
                .expect("opened")
                .push(context.connection_id.clone());
        }

        fn session_closed(&self, context: &TransportContext) {
            self.closed
                .lock()
                .expect("closed")
                .push(context.connection_id.clone());
        }
    }

    fn echo_document(id: u64, token: &str) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "method": "echo",
            "params": [token],
            "id": id
        }))
        .unwrap()
    }

    /// Empty close payload. `decode_wsu2` rejects a close payload of one byte.
    fn wsu2_close_frame() -> Vec<u8> {
        let mut frame = Vec::new();
        frame.extend_from_slice(b"WSU2");
        frame.push(1);
        frame.push(3);
        frame.extend_from_slice(&0_u32.to_be_bytes());
        frame
    }

    async fn send_ws_udp(socket: &UdpSocket, server: SocketAddr, packet_id: u64, payload: &[u8]) {
        let packet = encode_packet(Wire::Udp, KIND_REQUEST, packet_id, 0, SSRC, payload).unwrap();
        socket.send_to(&packet, server).await.unwrap();
    }

    async fn wait_gate(gate: &SlotGate, opened: usize, closed: usize, driven: usize, free: usize) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let opened_now = gate.opened.lock().expect("opened").len();
            let closed_now = gate.closed.lock().expect("closed").len();
            let driven_now = gate.driven.lock().expect("driven").len();
            let free_now = gate.slots.available_permits();
            if opened_now == opened
                && closed_now == closed
                && driven_now == driven
                && free_now == free
            {
                return;
            }
            if tokio::time::Instant::now() > deadline {
                panic!(
                    "gate opened {opened_now} closed {closed_now} driven {driven_now} free {free_now}, wanted opened {opened} closed {closed} driven {driven} free {free}"
                );
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn refused_datagram_peer_takes_no_session_and_close_returns_the_slot() {
        let gate = Arc::new(SlotGate {
            slots: Arc::new(Semaphore::new(1)),
            opened: std::sync::Mutex::new(Vec::new()),
            closed: std::sync::Mutex::new(Vec::new()),
            driven: std::sync::Mutex::new(Vec::new()),
        });
        let running = serve_ws_udp("127.0.0.1:0".parse().unwrap(), Arc::clone(&gate))
            .await
            .unwrap();
        let server = running.local_addr();

        let first = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let first_document = echo_document(1, "first");
        let first_frame = encode_wsu2_document(&first_document).unwrap();
        send_ws_udp(&first, server, 1, &first_frame).await;
        wait_gate(&gate, 1, 0, 1, 0).await;
        let first_id = gate.opened.lock().expect("opened")[0].clone();
        assert_eq!(
            gate.driven.lock().expect("driven").as_slice(),
            &[first_document.clone()]
        );

        let second = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let refused_document = echo_document(1, "refused");
        let refused_frame = encode_wsu2_document(&refused_document).unwrap();
        send_ws_udp(&second, server, 1, &refused_frame).await;
        let mut buf = [0_u8; 64];
        match tokio::time::timeout(Duration::from_secs(2), second.recv_from(&mut buf)).await {
            Ok(Ok((n, _))) => panic!("refused peer received {n} bytes"),
            Ok(Err(error)) => panic!("refused peer socket failed: {error}"),
            Err(_) => {}
        }
        assert_eq!(gate.opened.lock().expect("opened").as_slice(), &[first_id.clone()]);
        assert_eq!(
            gate.driven.lock().expect("driven").as_slice(),
            &[first_document.clone()]
        );
        assert_eq!(gate.slots.available_permits(), 0);

        let close = wsu2_close_frame();
        assert!(matches!(decode_app(Wrap::Wsu2, &close), Ok(App::Close)));
        send_ws_udp(&first, server, 2, &close).await;
        wait_gate(&gate, 1, 1, 1, 1).await;
        assert_eq!(gate.closed.lock().expect("closed").as_slice(), &[first_id]);

        let next = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let next_document = echo_document(1, "next");
        let next_frame = encode_wsu2_document(&next_document).unwrap();
        send_ws_udp(&next, server, 1, &next_frame).await;
        wait_gate(&gate, 2, 1, 2, 0).await;
        assert_eq!(
            gate.driven.lock().expect("driven").as_slice(),
            &[first_document, next_document]
        );
        running.shutdown().await;
    }

    async fn send_raw_udp(socket: &UdpSocket, server: SocketAddr, packet_id: u64, payload: &[u8]) {
        let packet = encode_packet(Wire::Udp, KIND_REQUEST, packet_id, 0, SSRC, payload).unwrap();
        socket.send_to(&packet, server).await.unwrap();
    }

    #[tokio::test]
    async fn raw_peer_idle_returns_the_slot_while_the_listener_runs() {
        let gate = Arc::new(SlotGate {
            slots: Arc::new(Semaphore::new(1)),
            opened: std::sync::Mutex::new(Vec::new()),
            closed: std::sync::Mutex::new(Vec::new()),
            driven: std::sync::Mutex::new(Vec::new()),
        });
        let running = serve_udp("127.0.0.1:0".parse().unwrap(), Arc::clone(&gate))
            .await
            .unwrap();
        let server = running.local_addr();

        let first = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let first_document = echo_document(1, "first");
        assert!(matches!(
            decode_app(Wrap::Raw, &first_document),
            Ok(App::Document(_))
        ));
        send_raw_udp(&first, server, 1, &first_document).await;
        wait_gate(&gate, 1, 0, 1, 0).await;
        let first_id = gate.opened.lock().expect("opened")[0].clone();

        let idle_deadline =
            tokio::time::Instant::now() + super::RAW_PEER_IDLE + Duration::from_secs(2);
        loop {
            let closed_now = gate.closed.lock().expect("closed").clone();
            let opened_now = gate.opened.lock().expect("opened").len();
            let free_now = gate.slots.available_permits();
            if closed_now.as_slice() == [first_id.clone()] && opened_now == 1 && free_now == 1 {
                break;
            }
            if tokio::time::Instant::now() > idle_deadline {
                panic!(
                    "raw peer stayed open: closed {closed_now:?} opened {opened_now} free {free_now}"
                );
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(running.local_addr(), server);

        let second = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let second_document = echo_document(1, "second");
        send_raw_udp(&second, server, 1, &second_document).await;
        wait_gate(&gate, 2, 1, 2, 0).await;
        let opened = gate.opened.lock().expect("opened").clone();
        assert_eq!(opened[0], first_id);
        assert_ne!(opened[1], first_id);
        assert_eq!(gate.closed.lock().expect("closed").as_slice(), &[first_id]);
        assert_eq!(
            gate.driven.lock().expect("driven").as_slice(),
            &[first_document, second_document]
        );
        running.shutdown().await;
    }
}
