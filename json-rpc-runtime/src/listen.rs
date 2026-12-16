//! Listeners on one [`RpcServer`].
//!
//! [`prepare_pem`] turns certificate bytes into the TLS acceptor and the QUIC
//! identity and keeps those bytes. [`listen`] binds TCP, UDP, TLS, and QUIC,
//! then each extra kind in [`ListenPlan::extras`]. A broker is not an extra
//! address: [`ListenPlan::mqtt`] and [`ListenPlan::amqp`] start one existing
//! server each, after those sockets.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use json_rpc_datagram::DatagramServer;
use json_rpc_ext::{EventNotification, EventServer};
use json_rpc_quic::QuicIdentity;
use json_rpc_server::RpcServer;
use json_rpc_tcp::{HttpHealthReport, RunningTcp, TlsAcceptor};
use json_rpc_transport::RuntimeMetrics;
use tokio::net::TcpListener;

use crate::{HealthHandle, TransportKind};

/// Address plan for [`listen`]. The sockets are still closed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListenPlan {
    /// Plain TCP listener.
    pub tcp: SocketAddr,
    /// UDP listener.
    pub udp: SocketAddr,
    /// TLS listener.
    pub tls: SocketAddr,
    /// QUIC listener.
    pub quic: SocketAddr,
    /// Extra listeners, started after the four above, in this order.
    pub extras: Vec<(TransportKind, SocketAddr)>,
    /// Passphrase for the single SRT socket. `None` leaves SRT closed.
    pub srt_passphrase: Option<String>,
    /// How long [`ListenHandle::close`] waits before it aborts the accept task
    /// and every session task that accept spawned.
    pub shutdown_deadline: Duration,
    /// MQTT server on this same registry. `None` does not start one.
    /// `Some` is one [`json_rpc_iot::serve_mqtt`] after the sockets are up.
    /// That call already accepts a raw document and a `WSU2` body.
    pub mqtt: Option<json_rpc_iot::MqttConfig>,
    /// AMQP server on this same registry. `None` does not start one.
    /// `Some` is one [`json_rpc_iot::serve_amqp`] after the sockets are up.
    /// That call already accepts a raw document and a `WSU2` body.
    pub amqp: Option<json_rpc_iot::AmqpConfig>,
}

/// TLS acceptor, QUIC identity, and the PEM bytes [`prepare_pem`] accepted.
///
/// `client_roots` starts empty. Empty roots keep [`json_rpc_quic::quic_endpoint`]
/// and [`json_rpc_quic::quic_endpoint_with_alpn`]. TCP TLS is unchanged.
pub struct PreparedCrypto {
    tls: TlsAcceptor,
    quic: QuicIdentity,
    cert_pem: Vec<u8>,
    key_pem: Vec<u8>,
    client_roots: Vec<u8>,
}

impl PreparedCrypto {
    /// Replace the client-root PEM used by the QUIC listeners.
    ///
    /// An empty slice keeps the former path. A non-empty slice is passed to
    /// [`json_rpc_quic::quic_endpoint_with_client_roots`]. The bytes are not
    /// copied into [`ListenError`].
    pub fn with_client_roots(mut self, roots_pem: &[u8]) -> Self {
        self.client_roots = roots_pem.to_vec();
        self
    }
}

/// Listeners started by [`listen`].
pub struct ListenHandle {
    tcp_addr: SocketAddr,
    udp_addr: SocketAddr,
    tls_addr: SocketAddr,
    quic_addr: SocketAddr,
    extras: Vec<(TransportKind, SocketAddr)>,
    tcp: RunningTcp,
    udp: DatagramServer,
    tls: RunningTcp,
    quic: json_rpc_quic::RunningQuic,
    extra_listeners: Vec<ExtraListener>,
    brokers: Vec<json_rpc_iot::RunningBroker>,
}

/// [`prepare_pem`] or [`listen`] could not finish.
#[derive(Debug)]
pub struct ListenError {
    message: String,
}

impl ListenError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl std::fmt::Display for ListenError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ListenError {}

impl ListenHandle {
    /// Local TCP address. Port `0` in the plan is the port the OS chose.
    pub fn tcp_addr(&self) -> SocketAddr {
        self.tcp_addr
    }

    /// Local UDP address. Port `0` in the plan is the port the OS chose.
    pub fn udp_addr(&self) -> SocketAddr {
        self.udp_addr
    }

    /// Local TLS address. Port `0` in the plan is the port the OS chose.
    pub fn tls_addr(&self) -> SocketAddr {
        self.tls_addr
    }

    /// Local QUIC address. Port `0` in the plan is the port the OS chose.
    pub fn quic_addr(&self) -> SocketAddr {
        self.quic_addr
    }

    /// Local address of a listener this call started.
    ///
    /// The four mandatory kinds match [`Self::tcp_addr`], [`Self::udp_addr`],
    /// [`Self::tls_addr`], and [`Self::quic_addr`]. A kind that was not in the
    /// plan is `None`.
    pub fn listener_addr(&self, kind: TransportKind) -> Option<SocketAddr> {
        match kind {
            TransportKind::Tcp => Some(self.tcp_addr),
            TransportKind::Udp => Some(self.udp_addr),
            TransportKind::Tls => Some(self.tls_addr),
            TransportKind::Quic => Some(self.quic_addr),
            other => self
                .extras
                .iter()
                .find(|(started, _)| *started == other)
                .map(|(_, addr)| *addr),
        }
    }

    /// Stop every listener this call started.
    ///
    /// Each listener waits at most [`ListenPlan::shutdown_deadline`], then
    /// aborts its accept task and the session tasks that accept spawned.
    pub async fn close(self) {
        let Self {
            tcp,
            udp,
            tls,
            quic,
            extra_listeners,
            brokers,
            ..
        } = self;
        tcp.shutdown().await;
        udp.shutdown().await;
        tls.shutdown().await;
        quic.shutdown().await;
        for extra in extra_listeners {
            extra.shutdown().await;
        }
        drop(brokers);
    }
}

/// Parse both PEM documents into the crypto [`listen`] will use.
///
/// The same bytes feed the TCP TLS acceptor and the QUIC identity. Both parses
/// finish before this function returns. The bytes stay in [`PreparedCrypto`]
/// so a later QUIC-family endpoint can call [`json_rpc_quic::quic_identity_from_pem`]
/// again. This function has no socket argument.
///
/// # Errors
///
/// Either PEM helper rejected the bytes.
pub fn prepare_pem(cert_pem: &[u8], key_pem: &[u8]) -> Result<PreparedCrypto, ListenError> {
    let tls = json_rpc_tcp::tls_acceptor_from_pem(cert_pem, key_pem)
        .map_err(|error| ListenError::new(error.to_string()))?;
    let quic = json_rpc_quic::quic_identity_from_pem(cert_pem, key_pem)
        .map_err(|error| ListenError::new(error.to_string()))?;
    Ok(PreparedCrypto {
        tls,
        quic,
        cert_pem: cert_pem.to_vec(),
        key_pem: key_pem.to_vec(),
        client_roots: Vec::new(),
    })
}

/// Bind the listeners in `plan` on one `server` registry.
///
/// TCP, UDP, TLS, and QUIC start first. Extra kinds then start in list order.
/// A later bind failure shuts down the listeners that already started.
/// `srt` and `ws-srt` share one [`json_rpc_datagram`] socket and one
/// [`json_rpc_websockets::serve_srt`] call when feature `srt` is on. With that
/// feature off, a plan that names either kind returns [`json_rpc_datagram::srt_unavailable`]
/// and shuts down listeners that already started.
///
/// `sctp` and `ws-sctp` keep the kernel socket when `IPPROTO_SCTP` binds, and
/// bind the userspace association of steps 1–4 on that same port. A refused
/// kernel socket binds only that association. One printed address is that port.
///
/// After those sockets, an empty broker URL is refused before any `serve_*`.
/// `mqtt: Some` then calls [`json_rpc_iot::serve_mqtt`] once.
/// `amqp: Some` then calls [`json_rpc_iot::serve_amqp`] once. `None` starts
/// nothing. A broker refusal stops the listeners already started and any
/// broker this call already started. It is not skipped.
///
/// # Errors
///
/// A socket bind failed, the QUIC endpoint could not be built, a requested
/// listener is not available in this build, or a broker URL was refused.
pub async fn listen(
    server: Arc<RpcServer>,
    plan: ListenPlan,
    crypto: PreparedCrypto,
) -> Result<ListenHandle, ListenError> {
    let PreparedCrypto {
        tls,
        quic,
        cert_pem,
        key_pem,
        client_roots,
    } = crypto;
    let mut bound = bind_four(&server, &plan, tls, quic, &client_roots).await?;
    bound.cert_pem = cert_pem;
    bound.key_pem = key_pem;
    bound.client_roots = client_roots;
    for (kind, addr) in &plan.extras {
        if let Err(error) = bound
            .add(*kind, *addr, &server, plan.srt_passphrase.as_deref())
            .await
        {
            bound.shutdown().await;
            return Err(ListenError::new(error.to_string()));
        }
    }
    if let Err(error) = reject_empty_broker_urls(&plan) {
        bound.shutdown().await;
        return Err(error);
    }
    let mqtt = plan.mqtt;
    let amqp = plan.amqp;
    if let Err(error) = start_brokers(&mut bound, &server, mqtt, amqp).await {
        bound.shutdown().await;
        return Err(error);
    }
    Ok(bound.into_handle())
}

/// [`listen`] after each open session is registered on `events`.
///
/// The registration id is the transport `connection_id`. The sender calls
/// [`RpcServer::try_notify`] directly. A refusal does not count that recipient.
/// [`listen`] itself stays without an event server.
///
/// # Errors
///
/// The same bind failures as [`listen`].
pub async fn listen_with_events(
    server: Arc<RpcServer>,
    plan: ListenPlan,
    crypto: PreparedCrypto,
    events: EventServer,
) -> Result<ListenHandle, ListenError> {
    let opened_server = Arc::clone(&server);
    let opened_events = events.clone();
    let closed_events = events;
    server.set_session_hooks(
        move |ctx| {
            let id = ctx.connection_id.clone();
            let notify_server = Arc::clone(&opened_server);
            let notify_id = id.clone();
            let _ = opened_events.bind_direct(
                id,
                Arc::new(move |notification: &EventNotification| {
                    let Some((dialect, features)) = notify_server.notification_dialect(&notify_id)
                    else {
                        return false;
                    };
                    let bytes = notification.to_document_bytes(dialect, features);
                    if bytes.is_empty() {
                        return false;
                    }
                    notify_server.try_notify(&notify_id, &bytes).is_ok()
                }),
            );
        },
        move |ctx| {
            closed_events.unbind(&ctx.connection_id);
        },
    );
    listen(server, plan, crypto).await
}

struct Bound {
    tcp: RunningTcp,
    udp: DatagramServer,
    tls: RunningTcp,
    quic: json_rpc_quic::RunningQuic,
    cert_pem: Vec<u8>,
    key_pem: Vec<u8>,
    client_roots: Vec<u8>,
    extras: Vec<(TransportKind, SocketAddr)>,
    extra_listeners: Vec<ExtraListener>,
    brokers: Vec<json_rpc_iot::RunningBroker>,
    srt_local: Option<SocketAddr>,
    deadline: Duration,
}

impl Bound {
    async fn add(
        &mut self,
        kind: TransportKind,
        addr: SocketAddr,
        server: &Arc<RpcServer>,
        passphrase: Option<&str>,
    ) -> Result<(), ListenError> {
        if matches!(kind, TransportKind::Srt | TransportKind::WebSocketSrt) {
            return self.add_srt(kind, addr, server, passphrase).await;
        }
        let mut started = start_extra(kind, addr, server, self).await?;
        started.set_shutdown_deadline(self.deadline);
        let local = started.local_addr();
        self.extra_listeners.push(started);
        self.extras.push((kind, local));
        Ok(())
    }

    async fn add_srt(
        &mut self,
        kind: TransportKind,
        addr: SocketAddr,
        server: &Arc<RpcServer>,
        passphrase: Option<&str>,
    ) -> Result<(), ListenError> {
        if let Some(reason) = json_rpc_datagram::srt_unavailable() {
            return Err(ListenError::new(reason));
        }
        if let Some(local) = self.srt_local {
            self.extras.push((kind, local));
            return Ok(());
        }
        let (addr, mut running) = start_srt(addr, server, passphrase).await?;
        running.set_shutdown_deadline(self.deadline);
        self.srt_local = Some(addr);
        self.extra_listeners.push(running);
        self.extras.push((kind, addr));
        Ok(())
    }

    fn into_handle(self) -> ListenHandle {
        ListenHandle {
            tcp_addr: self.tcp.local_addr(),
            udp_addr: self.udp.local_addr(),
            tls_addr: self.tls.local_addr(),
            quic_addr: self.quic.local_addr(),
            extras: self.extras,
            tcp: self.tcp,
            udp: self.udp,
            tls: self.tls,
            quic: self.quic,
            extra_listeners: self.extra_listeners,
            brokers: self.brokers,
        }
    }

    async fn shutdown(self) {
        let Self {
            tcp,
            udp,
            tls,
            quic,
            extra_listeners,
            brokers,
            ..
        } = self;
        tcp.shutdown().await;
        udp.shutdown().await;
        tls.shutdown().await;
        quic.shutdown().await;
        for extra in extra_listeners {
            extra.shutdown().await;
        }
        drop(brokers);
    }
}

async fn bind_four(
    server: &Arc<RpcServer>,
    plan: &ListenPlan,
    tls_acceptor: TlsAcceptor,
    quic_identity: QuicIdentity,
    client_roots: &[u8],
) -> Result<Bound, ListenError> {
    let deadline = plan.shutdown_deadline;
    let tcp_listener = TcpListener::bind(plan.tcp)
        .await
        .map_err(|error| ListenError::new(error.to_string()))?;
    let mut tcp = json_rpc_tcp::serve(tcp_listener, Arc::clone(server))
        .map_err(|error| ListenError::new(error.to_string()))?;
    tcp.set_shutdown_deadline(deadline);

    let mut udp = match json_rpc_datagram::serve_udp(plan.udp, Arc::clone(server)).await {
        Ok(udp) => udp,
        Err(error) => {
            tcp.shutdown().await;
            return Err(ListenError::new(error.to_string()));
        }
    };
    udp.set_shutdown_deadline(deadline);

    let tls_listener = match TcpListener::bind(plan.tls).await {
        Ok(listener) => listener,
        Err(error) => {
            tcp.shutdown().await;
            udp.shutdown().await;
            return Err(ListenError::new(error.to_string()));
        }
    };
    let mut tls = match json_rpc_tcp::serve_tls(tls_listener, Arc::clone(server), tls_acceptor) {
        Ok(tls) => tls,
        Err(error) => {
            tcp.shutdown().await;
            udp.shutdown().await;
            return Err(ListenError::new(error.to_string()));
        }
    };
    tls.set_shutdown_deadline(deadline);

    let endpoint = if client_roots.is_empty() {
        json_rpc_quic::quic_endpoint(plan.quic, quic_identity)
    } else {
        json_rpc_quic::quic_endpoint_with_client_roots(
            plan.quic,
            quic_identity,
            json_rpc_quic::QUIC_ALPN,
            client_roots,
        )
    };
    let endpoint = match endpoint {
        Ok(endpoint) => endpoint,
        Err(error) => {
            tcp.shutdown().await;
            udp.shutdown().await;
            tls.shutdown().await;
            return Err(ListenError::new(error.to_string()));
        }
    };
    let mut quic = match json_rpc_quic::serve(endpoint, Arc::clone(server)) {
        Ok(quic) => quic,
        Err(error) => {
            tcp.shutdown().await;
            udp.shutdown().await;
            tls.shutdown().await;
            return Err(ListenError::new(error.to_string()));
        }
    };
    quic.set_shutdown_deadline(deadline);

    Ok(Bound {
        tcp,
        udp,
        tls,
        quic,
        cert_pem: Vec::new(),
        key_pem: Vec::new(),
        client_roots: Vec::new(),
        extras: Vec::new(),
        extra_listeners: Vec::new(),
        brokers: Vec::new(),
        srt_local: None,
        deadline,
    })
}

macro_rules! quic_family {
    ($addr:expr, $bound:expr, $alpn:expr) => {{
        let identity = json_rpc_quic::quic_identity_from_pem(&$bound.cert_pem, &$bound.key_pem)
            .map_err(|error| ListenError::new(error.to_string()))?;
        if $bound.client_roots.is_empty() {
            json_rpc_quic::quic_endpoint_with_alpn($addr, identity, $alpn)
                .map_err(|error| ListenError::new(error.to_string()))?
        } else {
            json_rpc_quic::quic_endpoint_with_client_roots(
                $addr,
                identity,
                $alpn,
                &$bound.client_roots,
            )
            .map_err(|error| ListenError::new(error.to_string()))?
        }
    }};
}

fn sctp_userspace() -> bool {
    json_rpc_tcp::sctp_bind_rejected() || json_rpc_tcp::sctp_unavailable().is_some()
}

async fn listen_sctp_udp(
    addr: SocketAddr,
    server: &Arc<RpcServer>,
) -> Result<ExtraListener, ListenError> {
    let running = json_rpc_websockets::serve_sctp_udp(addr, Arc::clone(server))
        .await
        .map_err(|error| ListenError::new(error.to_string()))?;
    Ok(ExtraListener::SctpUdp(running))
}

async fn listen_ws_sctp_udp(
    addr: SocketAddr,
    server: &Arc<RpcServer>,
) -> Result<ExtraListener, ListenError> {
    let running = json_rpc_websockets::serve_ws_sctp_udp(addr, Arc::clone(server))
        .await
        .map_err(|error| ListenError::new(error.to_string()))?;
    Ok(ExtraListener::WsSctpUdp(running))
}

async fn listen_sctp_beside(
    addr: SocketAddr,
    server: &Arc<RpcServer>,
) -> Result<ExtraListener, ListenError> {
    if sctp_userspace() {
        return listen_sctp_udp(addr, server).await;
    }
    let listener = match json_rpc_tcp::SctpListener::bind(addr) {
        Ok(listener) => listener,
        // The kernel socket did not bind. The same association is the step-1 path.
        Err(_) => return listen_sctp_udp(addr, server).await,
    };
    let kernel = json_rpc_websockets::serve_sctp(listener, Arc::clone(server));
    let local = kernel.local_addr();
    match listen_sctp_udp(local, server).await {
        Ok(ExtraListener::SctpUdp(udp)) => Ok(ExtraListener::SctpBoth(kernel, udp)),
        Ok(other) => {
            other.shutdown().await;
            Ok(ExtraListener::Sctp(kernel))
        }
        // The association did not bind. The kernel socket still listens.
        Err(_) => Ok(ExtraListener::Sctp(kernel)),
    }
}

async fn listen_ws_sctp_beside(
    addr: SocketAddr,
    server: &Arc<RpcServer>,
) -> Result<ExtraListener, ListenError> {
    if sctp_userspace() {
        return listen_ws_sctp_udp(addr, server).await;
    }
    let listener = match json_rpc_tcp::SctpListener::bind(addr) {
        Ok(listener) => listener,
        // The kernel socket did not bind. The same association carries one WSU2 frame.
        Err(_) => return listen_ws_sctp_udp(addr, server).await,
    };
    let kernel = json_rpc_websockets::serve_ws_sctp(listener, Arc::clone(server));
    let local = kernel.local_addr();
    match listen_ws_sctp_udp(local, server).await {
        Ok(ExtraListener::WsSctpUdp(udp)) => Ok(ExtraListener::WsSctpBoth(kernel, udp)),
        Ok(other) => {
            other.shutdown().await;
            Ok(ExtraListener::WsSctp(kernel))
        }
        // The association did not bind. The kernel socket still listens.
        Err(_) => Ok(ExtraListener::WsSctp(kernel)),
    }
}

async fn start_extra(
    kind: TransportKind,
    addr: SocketAddr,
    server: &Arc<RpcServer>,
    bound: &Bound,
) -> Result<ExtraListener, ListenError> {
    match kind {
        TransportKind::Http1 => {
            let listener = TcpListener::bind(addr)
                .await
                .map_err(|error| ListenError::new(error.to_string()))?;
            let health: Arc<dyn HttpHealthReport> =
                Arc::new(HealthHandle::new(Arc::new(RuntimeMetrics::new())));
            let running =
                json_rpc_tcp::serve_http1_with_health(listener, Arc::clone(server), health)
                    .map_err(|error| ListenError::new(error.to_string()))?;
            Ok(ExtraListener::Http1(running))
        }
        TransportKind::WebSocketTcp => {
            let listener = bind_tcp(addr).await?;
            let running = json_rpc_websockets::serve_ws_tcp(listener, Arc::clone(server))
                .map_err(|error| ListenError::new(error.to_string()))?;
            Ok(ExtraListener::WsTcp(running))
        }
        TransportKind::WebSocketHttp1 => {
            let listener = bind_tcp(addr).await?;
            let running = json_rpc_websockets::serve_ws_http1(listener, Arc::clone(server))
                .map_err(|error| ListenError::new(error.to_string()))?;
            Ok(ExtraListener::WsHttp1(running))
        }
        TransportKind::WebSocketTls => {
            let listener = bind_tcp(addr).await?;
            let acceptor = json_rpc_tcp::tls_acceptor_from_pem_with_alpn(
                &bound.cert_pem,
                &bound.key_pem,
                b"http/1.1",
            )
            .map_err(|error| ListenError::new(error.to_string()))?;
            let running = json_rpc_websockets::serve_ws_tls(listener, Arc::clone(server), acceptor)
                .map_err(|error| ListenError::new(error.to_string()))?;
            Ok(ExtraListener::WsTls(running))
        }
        TransportKind::Http3 => {
            let endpoint = quic_family!(addr, bound, json_rpc_quic::H3_ALPN);
            let running = json_rpc_quic::serve_http3(endpoint, Arc::clone(server))
                .map_err(|error| ListenError::new(error.to_string()))?;
            Ok(ExtraListener::Http3(running))
        }
        TransportKind::WebSocketQuic => {
            let endpoint = quic_family!(addr, bound, json_rpc_quic::WS_QUIC_ALPN);
            let running = json_rpc_websockets::serve_ws_quic(endpoint, Arc::clone(server))
                .map_err(|error| ListenError::new(error.to_string()))?;
            Ok(ExtraListener::WsQuic(running))
        }
        TransportKind::WebSocketHttp3 => {
            let endpoint = quic_family!(addr, bound, json_rpc_quic::H3_ALPN);
            let running = json_rpc_websockets::serve_ws_http3(endpoint, Arc::clone(server))
                .map_err(|error| ListenError::new(error.to_string()))?;
            Ok(ExtraListener::WsHttp3(running))
        }
        TransportKind::Rtp => {
            datagram(json_rpc_datagram::serve_rtp(addr, Arc::clone(server)).await)
        }
        TransportKind::Rudp => {
            datagram(json_rpc_datagram::serve_rudp(addr, Arc::clone(server)).await)
        }
        TransportKind::WebSocketUdp => {
            datagram(json_rpc_datagram::serve_ws_udp(addr, Arc::clone(server)).await)
        }
        TransportKind::WebSocketRtp => {
            datagram(json_rpc_datagram::serve_ws_rtp(addr, Arc::clone(server)).await)
        }
        TransportKind::WebSocketRudp => {
            datagram(json_rpc_datagram::serve_ws_rudp(addr, Arc::clone(server)).await)
        }
        TransportKind::Sctp => listen_sctp_beside(addr, server).await,
        TransportKind::WebSocketSctp => listen_ws_sctp_beside(addr, server).await,
        TransportKind::Coap => {
            let running = json_rpc_iot::serve_coap(addr, Arc::clone(server))
                .await
                .map_err(|error| ListenError::new(error.to_string()))?;
            Ok(ExtraListener::Coap(running))
        }
        TransportKind::WebSocketCoap => {
            let running = json_rpc_iot::serve_ws_coap_udp(addr, Arc::clone(server))
                .await
                .map_err(|error| ListenError::new(error.to_string()))?;
            Ok(ExtraListener::Coap(running))
        }
        TransportKind::Tcp | TransportKind::Udp | TransportKind::Tls | TransportKind::Quic => {
            Err(ListenError::new(format!("{kind:?} uses a dedicated port")))
        }
        TransportKind::Mqtt
        | TransportKind::Amqp
        | TransportKind::WebSocketMqtt
        | TransportKind::WebSocketAmqp => Err(ListenError::new(format!(
            "{kind:?} is a broker URL on ListenPlan, not a bind address"
        ))),
        TransportKind::Srt | TransportKind::WebSocketSrt => {
            Err(ListenError::new("srt and ws-srt use one socket"))
        }
    }
}

fn reject_empty_broker_urls(plan: &ListenPlan) -> Result<(), ListenError> {
    if let Some(config) = &plan.mqtt
        && config.broker_url.trim().is_empty()
    {
        return Err(ListenError::new("MQTT URL is empty"));
    }
    if let Some(config) = &plan.amqp
        && config.broker_url.trim().is_empty()
    {
        return Err(ListenError::new("AMQP URL is empty"));
    }
    Ok(())
}

async fn start_brokers(
    bound: &mut Bound,
    server: &Arc<RpcServer>,
    mqtt: Option<json_rpc_iot::MqttConfig>,
    amqp: Option<json_rpc_iot::AmqpConfig>,
) -> Result<(), ListenError> {
    if let Some(config) = mqtt {
        let running = json_rpc_iot::serve_mqtt(config, Arc::clone(server))
            .await
            .map_err(|error| ListenError::new(error.to_string()))?;
        bound.brokers.push(running);
    }
    if let Some(config) = amqp {
        let running = json_rpc_iot::serve_amqp(config, Arc::clone(server))
            .await
            .map_err(|error| ListenError::new(error.to_string()))?;
        bound.brokers.push(running);
    }
    Ok(())
}

fn datagram(
    started: Result<DatagramServer, json_rpc_transport::TransportError>,
) -> Result<ExtraListener, ListenError> {
    started
        .map(ExtraListener::Datagram)
        .map_err(|error| ListenError::new(error.to_string()))
}

async fn bind_tcp(addr: SocketAddr) -> Result<TcpListener, ListenError> {
    TcpListener::bind(addr)
        .await
        .map_err(|error| ListenError::new(error.to_string()))
}

async fn start_srt(
    addr: SocketAddr,
    server: &Arc<RpcServer>,
    passphrase: Option<&str>,
) -> Result<(SocketAddr, ExtraListener), ListenError> {
    #[cfg(feature = "srt")]
    {
        let Some(passphrase) = passphrase else {
            return Err(ListenError::new("SRT passphrase is required"));
        };
        let listener = json_rpc_datagram::SrtListener::bind(addr, passphrase)
            .map_err(|error| ListenError::new(error.to_string()))?;
        let running = json_rpc_websockets::serve_srt(listener, Arc::clone(server));
        let local = running.local_addr();
        Ok((local, ExtraListener::Srt(running)))
    }
    #[cfg(not(feature = "srt"))]
    {
        let _ = (addr, server, passphrase);
        Err(ListenError::new(
            "libsrt is not linked; json-rpc-datagram was built without feature srt",
        ))
    }
}

enum ExtraListener {
    Http1(json_rpc_tcp::RunningHttp1),
    WsTcp(json_rpc_websockets::RunningWsTcp),
    WsHttp1(json_rpc_websockets::RunningWsHttp1),
    WsTls(json_rpc_websockets::RunningWsTls),
    Http3(json_rpc_quic::RunningHttp3),
    WsQuic(json_rpc_websockets::RunningWsQuic),
    WsHttp3(json_rpc_websockets::RunningWsHttp3),
    Datagram(DatagramServer),
    Sctp(json_rpc_websockets::RunningSctp),
    SctpUdp(json_rpc_websockets::RunningSctpUdp),
    SctpBoth(
        json_rpc_websockets::RunningSctp,
        json_rpc_websockets::RunningSctpUdp,
    ),
    WsSctp(json_rpc_websockets::RunningWsSctp),
    WsSctpUdp(json_rpc_websockets::RunningWsSctpUdp),
    WsSctpBoth(
        json_rpc_websockets::RunningWsSctp,
        json_rpc_websockets::RunningWsSctpUdp,
    ),
    Coap(json_rpc_iot::RunningCoap),
    #[cfg(feature = "srt")]
    Srt(json_rpc_websockets::RunningSrt),
}

impl ExtraListener {
    fn local_addr(&self) -> SocketAddr {
        match self {
            Self::Http1(running) => running.local_addr(),
            Self::WsTcp(running) => running.local_addr(),
            Self::WsHttp1(running) => running.local_addr(),
            Self::WsTls(running) => running.local_addr(),
            Self::Http3(running) => running.local_addr(),
            Self::WsQuic(running) => running.local_addr(),
            Self::WsHttp3(running) => running.local_addr(),
            Self::Datagram(running) => running.local_addr(),
            Self::Sctp(running) | Self::SctpBoth(running, _) => running.local_addr(),
            Self::SctpUdp(running) => running.local_addr(),
            Self::WsSctp(running) | Self::WsSctpBoth(running, _) => running.local_addr(),
            Self::WsSctpUdp(running) => running.local_addr(),
            Self::Coap(running) => running.local_addr(),
            #[cfg(feature = "srt")]
            Self::Srt(running) => running.local_addr(),
        }
    }

    fn set_shutdown_deadline(&mut self, deadline: Duration) {
        match self {
            Self::Http1(running) => running.set_shutdown_deadline(deadline),
            Self::WsTcp(running) => running.set_shutdown_deadline(deadline),
            Self::WsHttp1(running) => running.set_shutdown_deadline(deadline),
            Self::WsTls(running) => running.set_shutdown_deadline(deadline),
            Self::Http3(running) => running.set_shutdown_deadline(deadline),
            Self::WsQuic(running) => running.set_shutdown_deadline(deadline),
            Self::WsHttp3(running) => running.set_shutdown_deadline(deadline),
            Self::Datagram(running) => running.set_shutdown_deadline(deadline),
            Self::Sctp(running) => running.set_shutdown_deadline(deadline),
            Self::SctpUdp(running) => running.set_shutdown_deadline(deadline),
            Self::SctpBoth(kernel, udp) => {
                kernel.set_shutdown_deadline(deadline);
                udp.set_shutdown_deadline(deadline);
            }
            Self::WsSctp(running) => running.set_shutdown_deadline(deadline),
            Self::WsSctpUdp(running) => running.set_shutdown_deadline(deadline),
            Self::WsSctpBoth(kernel, udp) => {
                kernel.set_shutdown_deadline(deadline);
                udp.set_shutdown_deadline(deadline);
            }
            Self::Coap(running) => running.set_shutdown_deadline(deadline),
            #[cfg(feature = "srt")]
            Self::Srt(running) => running.set_shutdown_deadline(deadline),
        }
    }

    async fn shutdown(self) {
        match self {
            Self::Http1(running) => running.shutdown().await,
            Self::WsTcp(running) => running.shutdown().await,
            Self::WsHttp1(running) => running.shutdown().await,
            Self::WsTls(running) => running.shutdown().await,
            Self::Http3(running) => running.shutdown().await,
            Self::WsQuic(running) => running.shutdown().await,
            Self::WsHttp3(running) => running.shutdown().await,
            Self::Datagram(running) => running.shutdown().await,
            Self::Sctp(running) => running.shutdown().await,
            Self::SctpUdp(running) => running.shutdown().await,
            Self::SctpBoth(kernel, udp) => {
                kernel.shutdown().await;
                udp.shutdown().await;
            }
            Self::WsSctp(running) => running.shutdown().await,
            Self::WsSctpUdp(running) => running.shutdown().await,
            Self::WsSctpBoth(kernel, udp) => {
                kernel.shutdown().await;
                udp.shutdown().await;
            }
            Self::Coap(running) => running.shutdown().await,
            #[cfg(feature = "srt")]
            Self::Srt(running) => running.shutdown().await,
        }
    }
}

#[cfg(test)]
mod tests {
    mod broker {
        use std::{
            net::{Ipv4Addr, SocketAddr},
            sync::{
                Arc,
                atomic::{AtomicUsize, Ordering},
            },
            time::Duration,
        };

        use json_rpc_iot::{AmqpConfig, MqttConfig};
        use json_rpc_server::RpcServer;

        use super::super::{ListenPlan, listen, prepare_pem};
        use crate::TransportKind;

        fn loopback() -> SocketAddr {
            SocketAddr::from((Ipv4Addr::LOCALHOST, 0))
        }

        fn plan(
            tcp: SocketAddr,
            extras: Vec<(TransportKind, SocketAddr)>,
            mqtt: Option<MqttConfig>,
            amqp: Option<AmqpConfig>,
        ) -> ListenPlan {
            let address = loopback();
            ListenPlan {
                tcp,
                udp: address,
                tls: address,
                quic: address,
                extras,
                srt_passphrase: None,
                shutdown_deadline: Duration::from_secs(5),
                mqtt,
                amqp,
            }
        }

        fn crypto() -> super::super::PreparedCrypto {
            let identity =
                rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
            prepare_pem(
                identity.cert.pem().as_bytes(),
                identity.key_pair.serialize_pem().as_bytes(),
            )
            .unwrap()
        }

        async fn reserved_tcp() -> SocketAddr {
            let listener = tokio::net::TcpListener::bind(loopback()).await.unwrap();
            let address = listener.local_addr().unwrap();
            drop(listener);
            address
        }

        async fn refuse(plan: ListenPlan, tcp: SocketAddr) -> String {
            let server = Arc::new(RpcServer::new());
            let opened = Arc::new(AtomicUsize::new(0));
            let flag = Arc::clone(&opened);
            server.set_session_hooks(
                move |_| {
                    flag.fetch_add(1, Ordering::SeqCst);
                },
                |_| {},
            );
            let started = listen(server, plan, crypto()).await;
            let error = match started {
                Ok(handle) => {
                    handle.close().await;
                    panic!("broker listen kept the listeners");
                }
                Err(error) => error,
            };
            assert_eq!(opened.load(Ordering::SeqCst), 0);
            tokio::net::TcpListener::bind(tcp)
                .await
                .unwrap_or_else(|error| panic!("listener stayed up: {error}"));
            error.to_string()
        }

        #[tokio::test]
        async fn extras_broker_kind_is_not_a_bind_address() {
            for kind in [
                TransportKind::Mqtt,
                TransportKind::Amqp,
                TransportKind::WebSocketMqtt,
                TransportKind::WebSocketAmqp,
            ] {
                let tcp = reserved_tcp().await;
                let text = refuse(plan(tcp, vec![(kind, loopback())], None, None), tcp).await;
                assert_eq!(
                    text,
                    format!("{kind:?} is a broker URL on ListenPlan, not a bind address")
                );
                assert!(!text.contains("gateway"), "{text}");
            }
        }

        #[tokio::test]
        async fn whitespace_mqtt_url_stops_listeners_without_a_session() {
            let tcp = reserved_tcp().await;
            let mqtt = MqttConfig {
                broker_url: "   ".to_owned(),
                ..MqttConfig::default()
            };
            let text = refuse(plan(tcp, Vec::new(), Some(mqtt), None), tcp).await;
            assert_eq!(text, "MQTT URL is empty");
            assert!(!text.contains("gateway"), "{text}");

            let tcp = reserved_tcp().await;
            let mqtt = MqttConfig {
                broker_url: String::new(),
                ..MqttConfig::default()
            };
            let amqp = AmqpConfig {
                broker_url: "amqp://127.0.0.1:9/%2f".to_owned(),
                ..AmqpConfig::default()
            };
            let text = refuse(plan(tcp, Vec::new(), Some(mqtt), Some(amqp)), tcp).await;
            assert_eq!(text, "MQTT URL is empty");

            let tcp = reserved_tcp().await;
            let mqtt = MqttConfig {
                broker_url: "mqtt://127.0.0.1:9".to_owned(),
                ..MqttConfig::default()
            };
            let amqp = AmqpConfig {
                broker_url: " \t ".to_owned(),
                ..AmqpConfig::default()
            };
            let text = refuse(plan(tcp, Vec::new(), Some(mqtt), Some(amqp)), tcp).await;
            assert_eq!(text, "AMQP URL is empty");
        }

        #[tokio::test]
        #[cfg(not(feature = "mqtt"))]
        async fn feature_off_returns_the_not_linked_text_and_stops_listeners() {
            let tcp = reserved_tcp().await;
            let mqtt = MqttConfig {
                broker_url: "mqtt://127.0.0.1:9".to_owned(),
                ..MqttConfig::default()
            };
            let text = refuse(plan(tcp, Vec::new(), Some(mqtt), None), tcp).await;
            assert_eq!(text, json_rpc_iot::MQTT_NOT_LINKED);
        }

        #[tokio::test]
        #[cfg(not(feature = "amqp"))]
        async fn feature_off_amqp_returns_the_not_linked_text_and_stops_listeners() {
            let tcp = reserved_tcp().await;
            let amqp = AmqpConfig {
                broker_url: "amqp://127.0.0.1:9/%2f".to_owned(),
                ..AmqpConfig::default()
            };
            let text = refuse(plan(tcp, Vec::new(), None, Some(amqp)), tcp).await;
            assert_eq!(text, json_rpc_iot::AMQP_NOT_LINKED);
        }
    }

    mod beside {
        use std::{
            net::{Ipv4Addr, SocketAddr},
            sync::Arc,
            time::Duration,
        };

        use json_rpc_server::RpcServer;
        use json_rpc_tcp::{ConnectionFraming, UdpSctpStream};
        use json_rpc_websockets::EnvelopeCodec;
        use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};

        use super::super::{ListenPlan, listen, prepare_pem};
        use crate::TransportKind;

        fn loopback() -> SocketAddr {
            SocketAddr::from((Ipv4Addr::LOCALHOST, 0))
        }

        fn crypto() -> super::super::PreparedCrypto {
            let identity =
                rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
            prepare_pem(
                identity.cert.pem().as_bytes(),
                identity.key_pair.serialize_pem().as_bytes(),
            )
            .unwrap()
        }

        fn plan(extras: Vec<(TransportKind, SocketAddr)>) -> ListenPlan {
            let address = loopback();
            ListenPlan {
                tcp: address,
                udp: address,
                tls: address,
                quic: address,
                extras,
                srt_passphrase: None,
                shutdown_deadline: Duration::from_secs(5),
                mqtt: None,
                amqp: None,
            }
        }

        async fn read_exact<R>(read: &mut R, buf: &mut [u8])
        where
            R: AsyncRead + Unpin,
        {
            tokio::time::timeout(Duration::from_secs(3), read.read_exact(buf))
                .await
                .unwrap_or_else(|_| panic!("read timed out"))
                .unwrap();
        }

        async fn open_udp(addr: SocketAddr, bare: bool) -> (json_rpc_tcp::UdpSctpRead, json_rpc_tcp::UdpSctpWrite) {
            let client = UdpSctpStream::connect(addr).await.unwrap_or_else(|error| {
                let text = error.to_string();
                assert!(!text.contains("SCTP is not available"), "{text}");
                assert!(!text.contains("SCTP association was not established"), "{text}");
                panic!("association: {text}");
            });
            let (mut read, write) = client.into_split();
            if bare {
                read = read.bare();
            }
            (read, write)
        }

        async fn read_body<R>(read: &mut R, bare: bool) -> Vec<u8>
        where
            R: AsyncRead + Unpin,
        {
            if bare {
                let mut header = [0_u8; 10];
                read_exact(read, &mut header).await;
                assert_eq!(&header[..4], b"WSU2");
                let len = u32::from_be_bytes(header[6..10].try_into().unwrap()) as usize;
                let mut body = vec![0_u8; len];
                read_exact(read, &mut body).await;
                body
            } else {
                let mut len_buf = [0_u8; 4];
                read_exact(read, &mut len_buf).await;
                let len = u32::from_be_bytes(len_buf) as usize;
                let mut body = vec![0_u8; len];
                read_exact(read, &mut body).await;
                body
            }
        }

        async fn udp_document(addr: SocketAddr, frame: &[u8], bare: bool) -> Vec<u8> {
            let (mut read, mut write) = open_udp(addr, bare).await;
            write.write_all(frame).await.unwrap();
            read_body(&mut read, bare).await
        }

        async fn udp_two(addr: SocketAddr, first: &[u8], second: &[u8], bare: bool) -> (Vec<u8>, Vec<u8>) {
            let (mut read, mut write) = open_udp(addr, bare).await;
            write.write_all(first).await.unwrap();
            let one = read_body(&mut read, bare).await;
            write.write_all(second).await.unwrap();
            let two = read_body(&mut read, bare).await;
            (one, two)
        }

        fn assert_own(body: &[u8], own: &str, other: &str) {
            let text = String::from_utf8(body.to_vec()).unwrap();
            assert!(text.contains(own), "{text}");
            assert!(!text.contains(other), "{text}");
            assert!(!text.contains("-32603"), "{text}");
            assert!(!text.contains("SCTP is not available"), "{text}");
            assert!(!text.contains("SCTP association was not established"), "{text}");
        }

        #[tokio::test]
        async fn userspace_association_reaches_the_printed_sctp_port() {
            let server = Arc::new(
                RpcServer::builder()
                    .register("echo", |params| async move { Ok(params) })
                    .unwrap()
                    .build(),
            );
            let handle = listen(
                server,
                plan(vec![
                    (TransportKind::Sctp, loopback()),
                    (TransportKind::WebSocketSctp, loopback()),
                ]),
                crypto(),
            )
            .await
            .unwrap();
            let sctp = handle.listener_addr(TransportKind::Sctp).unwrap();
            let ws = handle.listener_addr(TransportKind::WebSocketSctp).unwrap();
            assert_ne!(sctp.port(), 0);
            assert_ne!(ws.port(), 0);
            assert_ne!(sctp.port(), ws.port());

            let raw = br#"{"jsonrpc":"2.0","id":1,"method":"echo","params":["beside-sctp"]}"#;
            let body = udp_document(sctp, raw, false).await;
            let text = String::from_utf8(body).unwrap();
            assert!(text.contains("beside-sctp"), "{text}");
            assert!(!text.contains("SCTP is not available"), "{text}");

            let document = br#"{"jsonrpc":"2.0","id":2,"method":"echo","params":["beside-ws"]}"#;
            let frame = EnvelopeCodec.encode_document(document).unwrap();
            let body = udp_document(ws, &frame, true).await;
            let text = String::from_utf8(body).unwrap();
            assert!(text.contains("beside-ws"), "{text}");
            assert!(text.starts_with('{'), "{text}");
            assert!(!text.contains("SCTP is not available"), "{text}");

            if json_rpc_tcp::sctp_unavailable().is_none() && !json_rpc_tcp::sctp_bind_rejected() {
                let kernel = json_rpc_tcp::SctpStream::connect(sctp).await;
                let error = kernel.as_ref().err().map(|error| error.to_string());
                let text = error.unwrap_or_default();
                assert!(!text.contains("SCTP is not available"), "{text}");
                assert!(kernel.is_ok(), "{text}");
            }

            handle.close().await;
        }

        #[tokio::test]
        async fn two_userspace_echoes_return_their_own_payloads() {
            let server = Arc::new(
                RpcServer::builder()
                    .register("echo", |params| async move { Ok(params) })
                    .unwrap()
                    .build(),
            );
            let handle = listen(
                server,
                plan(vec![
                    (TransportKind::Sctp, loopback()),
                    (TransportKind::WebSocketSctp, loopback()),
                ]),
                crypto(),
            )
            .await
            .unwrap();
            let sctp = handle.listener_addr(TransportKind::Sctp).unwrap();
            let ws = handle.listener_addr(TransportKind::WebSocketSctp).unwrap();
            let raw_a = br#"{"jsonrpc":"2.0","id":1,"method":"echo","params":["qa-a"]}"#;
            let raw_b = br#"{"jsonrpc":"2.0","id":2,"method":"echo","params":["qa-b"]}"#;
            let first = udp_document(sctp, raw_a, false).await;
            let second = udp_document(sctp, raw_b, false).await;
            assert_own(&first, "qa-a", "qa-b");
            assert_own(&second, "qa-b", "qa-a");

            let (left, right) = tokio::join!(
                udp_document(sctp, raw_a, false),
                udp_document(sctp, raw_b, false),
            );
            assert_own(&left, "qa-a", "qa-b");
            assert_own(&right, "qa-b", "qa-a");

            let (one, two) = udp_two(sctp, raw_a, raw_b, false).await;
            assert_own(&one, "qa-a", "qa-b");
            assert_own(&two, "qa-b", "qa-a");

            let frame_a = EnvelopeCodec
                .encode_document(br#"{"jsonrpc":"2.0","id":3,"method":"echo","params":["ws-a"]}"#)
                .unwrap();
            let frame_b = EnvelopeCodec
                .encode_document(br#"{"jsonrpc":"2.0","id":4,"method":"echo","params":["ws-b"]}"#)
                .unwrap();
            let ws_first = udp_document(ws, &frame_a, true).await;
            let ws_second = udp_document(ws, &frame_b, true).await;
            assert_own(&ws_first, "ws-a", "ws-b");
            assert_own(&ws_second, "ws-b", "ws-a");

            let (ws_left, ws_right) = tokio::join!(
                udp_document(ws, &frame_a, true),
                udp_document(ws, &frame_b, true),
            );
            assert_own(&ws_left, "ws-a", "ws-b");
            assert_own(&ws_right, "ws-b", "ws-a");

            let (ws_one, ws_two) = udp_two(ws, &frame_a, &frame_b, true).await;
            assert_own(&ws_one, "ws-a", "ws-b");
            assert_own(&ws_two, "ws-b", "ws-a");

            if json_rpc_tcp::sctp_unavailable().is_none() && !json_rpc_tcp::sctp_bind_rejected() {
                let kernel = json_rpc_tcp::SctpStream::connect(sctp).await;
                let text = kernel.as_ref().err().map(|error| error.to_string()).unwrap_or_default();
                assert!(!text.contains("SCTP is not available"), "{text}");
                assert!(kernel.is_ok(), "{text}");
            }

            handle.close().await;
        }
    }
}
