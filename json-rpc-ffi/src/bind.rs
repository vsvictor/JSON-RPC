//! Concrete client the foreign boundary can construct.
//!
//! `connect_*` uses the facade re-exports. The generic [`crate::FfiClient`] stays
//! available for a carrier the caller already holds.

use std::future::Future;
use std::net::{SocketAddr, ToSocketAddrs};
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use json_rpc::client::ClientTransportFuture;
use json_rpc::{
    CancellationToken, InboundFuture, MessageFlow, RpcClientTransport, SessionObserver,
};
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;

use crate::{SessionNotify, StreamHandler};
use crate::client::{FfiClient, FfiError};

/// Boundary failure. One variant carries the [`FfiError`] text.
#[derive(Debug, uniffi::Error)]
#[uniffi(name = "FfiError")]
pub enum BindingError {
    /// Text from the Rust [`FfiError`].
    FfiError(String),
}

impl std::fmt::Display for BindingError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::FfiError(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for BindingError {}

impl From<FfiError> for BindingError {
    fn from(error: FfiError) -> Self {
        Self::FfiError(error.to_string())
    }
}

/// Foreign client. Bindings see the name `FfiClient`.
#[derive(uniffi::Object)]
#[uniffi(name = "FfiClient")]
pub struct BoundClient {
    inner: FfiClient<ClientSlot>,
}

#[uniffi::export(name = "FfiClient")]
impl BoundClient {
    /// One unary call. The string is the JSON value of the terminal success.
    ///
    /// # Errors
    ///
    /// [`BindingError`] when [`FfiClient::call`] fails.
    pub fn call(
        &self,
        method: String,
        params_json: Option<String>,
    ) -> Result<String, BindingError> {
        self.inner
            .call(method, params_json)
            .map_err(BindingError::from)
    }

    /// One batch. The string is a JSON array of response objects in request order.
    ///
    /// # Errors
    ///
    /// [`BindingError`] when [`FfiClient::batch`] fails.
    pub fn batch(&self, elements_json: String) -> Result<String, BindingError> {
        self.inner
            .batch(elements_json)
            .map_err(BindingError::from)
    }

    /// Apply a dialect preference and return the negotiated result object.
    ///
    /// # Errors
    ///
    /// [`BindingError`] when [`FfiClient::negotiate`] fails.
    pub fn negotiate(&self, preference_json: String) -> Result<String, BindingError> {
        self.inner
            .negotiate(preference_json)
            .map_err(BindingError::from)
    }

    /// One observed call. `on_event` runs once per event.
    ///
    /// # Errors
    ///
    /// [`BindingError`] when [`FfiClient::request_observed`] fails.
    pub fn request_observed(
        &self,
        method: String,
        params_json: Option<String>,
        options_json: Option<String>,
        handler: Arc<dyn StreamHandler>,
    ) -> Result<(), BindingError> {
        self.inner
            .request_observed(method, params_json, options_json, handler)
            .map_err(BindingError::from)
    }

    /// Session notifications. `on_notification` is not a call's `on_event`.
    ///
    /// # Errors
    ///
    /// [`BindingError`] when [`FfiClient::observe_session`] fails.
    pub fn observe_session(&self, handler: Arc<dyn SessionNotify>) -> Result<(), BindingError> {
        self.inner
            .observe_session(handler)
            .map_err(BindingError::from)
    }

    /// One transport ping on the carrier this client holds.
    ///
    /// # Errors
    ///
    /// [`BindingError`] when [`FfiClient::transport_ping`] fails.
    pub fn transport_ping(&self) -> Result<(), BindingError> {
        self.inner.transport_ping().map_err(BindingError::from)
    }

    /// One restore on that same carrier.
    ///
    /// # Errors
    ///
    /// [`BindingError`] when [`FfiClient::restore_connection`] fails.
    pub fn restore_connection(&self) -> Result<(), BindingError> {
        self.inner.restore_connection().map_err(BindingError::from)
    }

    /// One close on that same carrier.
    ///
    /// # Errors
    ///
    /// [`BindingError`] when [`FfiClient::close`] fails.
    pub fn close(&self) -> Result<(), BindingError> {
        self.inner.close().map_err(BindingError::from)
    }
}

enum ClientSlot {
    Tcp(json_rpc::TcpClientTransport),
    Http1(json_rpc::Http1ClientTransport),
    WsTcp(json_rpc::WsTcpClientTransport),
    WsHttp1(json_rpc::WsHttp1ClientTransport),
    Udp(json_rpc::UdpClientTransport),
    Rtp(json_rpc::RtpClientTransport),
    Rudp(json_rpc::RudpClientTransport),
    UdpLite(json_rpc::UdpLiteClientTransport),
    Dccp(json_rpc::DccpClientTransport),
    WsUdp(json_rpc::WsUdpClientTransport),
    WsRtp(json_rpc::WsRtpClientTransport),
    WsRudp(json_rpc::WsRudpClientTransport),
    WsUdpLite(json_rpc::WsUdpLiteClientTransport),
    WsDccp(json_rpc::WsDccpClientTransport),
    Coap(json_rpc::CoapClientTransport),
    WsCoap(json_rpc::WebSocketCoapClientTransport),
    Sctp(json_rpc::SctpClientTransport),
    WsSctp(json_rpc::WsSctpClientTransport),
    Tls(json_rpc::TlsClientTransport),
    WsTls(json_rpc::WsTlsClientTransport),
    Quic(json_rpc::QuicClientTransport),
    Http3(json_rpc::Http3ClientTransport),
    WsQuic(json_rpc::WsQuicClientTransport),
    WsHttp3(json_rpc::WsHttp3ClientTransport),
    #[cfg(feature = "mqtt")]
    Mqtt(json_rpc::MqttClientTransport),
    #[cfg(feature = "mqtt")]
    WsMqtt(json_rpc::WebSocketMqttClientTransport),
    #[cfg(feature = "amqp")]
    Amqp(json_rpc::AmqpClientTransport),
    #[cfg(feature = "amqp")]
    WsAmqp(json_rpc::WebSocketAmqpClientTransport),
    #[cfg(feature = "srt")]
    Srt(json_rpc::SrtClientTransport),
    #[cfg(feature = "srt")]
    WsSrt(json_rpc::WsSrtClientTransport),
}

type ControlFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), json_rpc::TransportError>> + Send + 'a>>;

type ExchangeFuture<'a> = Pin<
    Box<
        dyn Future<
                Output = Result<
                    tokio::sync::mpsc::Receiver<Result<Bytes, json_rpc::TransportError>>,
                    json_rpc::TransportError,
                >,
            > + Send
            + 'a,
    >,
>;

macro_rules! forward {
    ($slot:expr, $method:ident ( $($arg:expr),* )) => {
        match $slot {
            Self::Tcp(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::Http1(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::WsTcp(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::WsHttp1(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::Udp(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::Rtp(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::Rudp(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::UdpLite(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::Dccp(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::WsUdp(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::WsRtp(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::WsRudp(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::WsUdpLite(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::WsDccp(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::Coap(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::WsCoap(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::Sctp(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::WsSctp(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::Tls(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::WsTls(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::Quic(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::Http3(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::WsQuic(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            Self::WsHttp3(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            #[cfg(feature = "mqtt")]
            Self::Mqtt(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            #[cfg(feature = "mqtt")]
            Self::WsMqtt(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            #[cfg(feature = "amqp")]
            Self::Amqp(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            #[cfg(feature = "amqp")]
            Self::WsAmqp(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            #[cfg(feature = "srt")]
            Self::Srt(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
            #[cfg(feature = "srt")]
            Self::WsSrt(inner) => json_rpc::RpcClientTransport::$method(inner $(, $arg)*),
        }
    };
}

impl RpcClientTransport for ClientSlot {
    fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
        forward!(self, send(message))
    }

    fn message_flow(&self) -> MessageFlow {
        forward!(self, message_flow())
    }

    fn open_exchange<'a>(
        &'a self,
        message: Bytes,
        cancel: CancellationToken,
        buffer: usize,
    ) -> ExchangeFuture<'a> {
        forward!(self, open_exchange(message, cancel, buffer))
    }

    fn supports_transport_ping(&self) -> bool {
        forward!(self, supports_transport_ping())
    }

    fn transport_ping<'a>(&'a self) -> ControlFuture<'a> {
        forward!(self, transport_ping())
    }

    fn restore<'a>(&'a self) -> ControlFuture<'a> {
        forward!(self, restore())
    }

    fn supports_reconnect(&self) -> bool {
        forward!(self, supports_reconnect())
    }

    fn reconnect<'a>(&'a self) -> ControlFuture<'a> {
        forward!(self, reconnect())
    }

    fn close<'a>(&'a self) -> ControlFuture<'a> {
        forward!(self, close())
    }

    fn accept_inbound<'a>(&'a self) -> InboundFuture<'a> {
        forward!(self, accept_inbound())
    }

    fn set_session_observer(&self, observer: SessionObserver) {
        forward!(self, set_session_observer(observer))
    }
}

fn transport_error(error: json_rpc::TransportError) -> BindingError {
    BindingError::FfiError(error.to_string())
}

fn resolve(host: &str, port: u16) -> Result<SocketAddr, BindingError> {
    let mut addresses = (host, port)
        .to_socket_addrs()
        .map_err(|error| BindingError::FfiError(error.to_string()))?;
    match addresses.next() {
        Some(address) => Ok(address),
        None => Err(BindingError::FfiError("unresolvable address".to_owned())),
    }
}

fn open_slot(
    future: impl Future<Output = Result<ClientSlot, BindingError>>,
) -> Result<Arc<BoundClient>, BindingError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .enable_io()
        .build()
        .map_err(|error| BindingError::FfiError(error.to_string()))?;
    let slot = runtime.block_on(future)?;
    let inner = FfiClient::new_on(runtime, slot);
    Ok(Arc::new(BoundClient { inner }))
}

fn connect_address<F, Fut>(
    host: &str,
    port: u16,
    connect: F,
) -> Result<Arc<BoundClient>, BindingError>
where
    F: FnOnce(SocketAddr) -> Fut,
    Fut: Future<Output = Result<ClientSlot, BindingError>>,
{
    let address = resolve(host, port)?;
    open_slot(connect(address))
}

fn srt_reason() -> String {
    match json_rpc::srt_unavailable() {
        Some(reason) => reason,
        None => "libsrt is not linked; json-rpc-datagram was built without feature srt".to_owned(),
    }
}

fn tls_config(alpn: &[u8], ca_pem: &[u8]) -> Result<Arc<rustls::ClientConfig>, BindingError> {
    let mut roots = rustls::RootCertStore::empty();
    let mut count = 0_usize;
    for item in CertificateDer::pem_slice_iter(ca_pem) {
        let cert = item.map_err(|error| BindingError::FfiError(error.to_string()))?;
        roots
            .add(cert)
            .map_err(|error| BindingError::FfiError(error.to_string()))?;
        count += 1;
    }
    if count == 0 {
        return Err(BindingError::FfiError("empty PEM".to_owned()));
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let versions: &[&rustls::SupportedProtocolVersion] =
        &[&rustls::version::TLS12, &rustls::version::TLS13];
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .map_err(|error| BindingError::FfiError(error.to_string()))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![alpn.to_vec()];
    Ok(Arc::new(config))
}

fn build_quic_endpoint(alpn: &[u8], ca_pem: &[u8]) -> Result<quinn::Endpoint, BindingError> {
    let mut roots = rustls::RootCertStore::empty();
    let mut count = 0_usize;
    for item in CertificateDer::pem_slice_iter(ca_pem) {
        let cert = item.map_err(|error| BindingError::FfiError(error.to_string()))?;
        roots
            .add(cert)
            .map_err(|error| BindingError::FfiError(error.to_string()))?;
        count += 1;
    }
    if count == 0 {
        return Err(BindingError::FfiError("empty PEM".to_owned()));
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut tls = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|error| BindingError::FfiError(error.to_string()))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![alpn.to_vec()];
    let mut endpoint_config = quinn::EndpointConfig::default();
    let mut transport = quinn::TransportConfig::default();
    json_rpc::apply_quic_profile(
        &mut endpoint_config,
        &mut transport,
        &json_rpc::QuicProfile::default(),
    )
    .map_err(|error| BindingError::FfiError(error.to_string()))?;
    let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls)
        .map_err(|error| BindingError::FfiError(error.to_string()))?;
    let mut client_config = quinn::ClientConfig::new(Arc::new(crypto));
    client_config.transport_config(Arc::new(transport));
    let runtime = quinn::default_runtime()
        .ok_or_else(|| BindingError::FfiError("quic runtime is missing".to_owned()))?;
    let socket = std::net::UdpSocket::bind((std::net::Ipv4Addr::UNSPECIFIED, 0))
        .map_err(|error| BindingError::FfiError(error.to_string()))?;
    socket
        .set_nonblocking(true)
        .map_err(|error| BindingError::FfiError(error.to_string()))?;
    let mut endpoint = quinn::Endpoint::new(endpoint_config, None, socket, runtime)
        .map_err(|error| BindingError::FfiError(error.to_string()))?;
    endpoint.set_default_client_config(client_config);
    Ok(endpoint)
}

enum QuicFamily {
    Quic,
    Http3,
    WsQuic,
    WsHttp3,
}

fn connect_tls_family(
    host: String,
    port: u16,
    pem: Vec<u8>,
    alpn: &[u8],
    websocket: bool,
) -> Result<Arc<BoundClient>, BindingError> {
    let config = tls_config(alpn, &pem)?;
    let server_name = host.clone();
    connect_address(&host, port, move |address| async move {
        if websocket {
            let transport = json_rpc::WsTlsClientTransport::connect(address, &server_name, config)
                .await
                .map_err(transport_error)?;
            Ok(ClientSlot::WsTls(transport))
        } else {
            let transport = json_rpc::TlsClientTransport::connect(address, &server_name, config)
                .await
                .map_err(transport_error)?;
            Ok(ClientSlot::Tls(transport))
        }
    })
}

fn connect_quic_family(
    host: String,
    port: u16,
    pem: Vec<u8>,
    alpn: &'static [u8],
    family: QuicFamily,
) -> Result<Arc<BoundClient>, BindingError> {
    if pem.is_empty() {
        return Err(BindingError::FfiError("empty PEM".to_owned()));
    }
    let address = resolve(&host, port)?;
    let server_name = host;
    open_slot(async move {
        let endpoint = build_quic_endpoint(alpn, &pem)?;
        match family {
            QuicFamily::Quic => {
                let transport =
                    json_rpc::QuicClientTransport::connect(endpoint, address, &server_name)
                        .await
                        .map_err(transport_error)?;
                Ok(ClientSlot::Quic(transport))
            }
            QuicFamily::Http3 => {
                let transport =
                    json_rpc::Http3ClientTransport::connect(&endpoint, address, &server_name)
                        .await
                        .map_err(transport_error)?;
                Ok(ClientSlot::Http3(transport))
            }
            QuicFamily::WsQuic => {
                let transport =
                    json_rpc::WsQuicClientTransport::connect(&endpoint, address, &server_name)
                        .await
                        .map_err(transport_error)?;
                Ok(ClientSlot::WsQuic(transport))
            }
            QuicFamily::WsHttp3 => {
                let transport =
                    json_rpc::WsHttp3ClientTransport::connect(&endpoint, address, &server_name)
                        .await
                        .map_err(transport_error)?;
                Ok(ClientSlot::WsHttp3(transport))
            }
        }
    })
}

/// TCP newline client.
///
/// # Errors
///
/// [`BindingError`] when `host` does not resolve or the facade `connect` fails.
#[uniffi::export]
pub fn connect_tcp(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    connect_address(&host, port, |address| async move {
        let transport = json_rpc::TcpClientTransport::connect(address)
            .await
            .map_err(transport_error)?;
        Ok(ClientSlot::Tcp(transport))
    })
}

/// HTTP/1 client.
///
/// # Errors
///
/// [`BindingError`] when `host` does not resolve or the facade `connect` fails.
#[uniffi::export]
pub fn connect_http1(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    connect_address(&host, port, |address| async move {
        let transport = json_rpc::Http1ClientTransport::connect(address)
            .await
            .map_err(transport_error)?;
        Ok(ClientSlot::Http1(transport))
    })
}

/// Project WebSocket envelope on TCP.
///
/// # Errors
///
/// [`BindingError`] when `host` does not resolve or the facade `connect` fails.
#[uniffi::export]
pub fn connect_ws_tcp(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    connect_address(&host, port, |address| async move {
        let transport = json_rpc::WsTcpClientTransport::connect(address)
            .await
            .map_err(transport_error)?;
        Ok(ClientSlot::WsTcp(transport))
    })
}

/// RFC 6455 on HTTP/1.
///
/// # Errors
///
/// [`BindingError`] when `host` does not resolve or the facade `connect` fails.
#[uniffi::export]
pub fn connect_ws_http1(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    connect_address(&host, port, |address| async move {
        let transport = json_rpc::WsHttp1ClientTransport::connect(address)
            .await
            .map_err(transport_error)?;
        Ok(ClientSlot::WsHttp1(transport))
    })
}

/// UDP client.
///
/// # Errors
///
/// [`BindingError`] when `host` does not resolve or the facade `connect` fails.
#[uniffi::export]
pub fn connect_udp(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    connect_address(&host, port, |address| async move {
        let transport = json_rpc::UdpClientTransport::connect(address)
            .await
            .map_err(transport_error)?;
        Ok(ClientSlot::Udp(transport))
    })
}

/// RTP client.
///
/// # Errors
///
/// [`BindingError`] when `host` does not resolve or the facade `connect` fails.
#[uniffi::export]
pub fn connect_rtp(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    connect_address(&host, port, |address| async move {
        let transport = json_rpc::RtpClientTransport::connect(address)
            .await
            .map_err(transport_error)?;
        Ok(ClientSlot::Rtp(transport))
    })
}

/// RUDP client.
///
/// # Errors
///
/// [`BindingError`] when `host` does not resolve or the facade `connect` fails.
#[uniffi::export]
pub fn connect_rudp(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    connect_address(&host, port, |address| async move {
        let transport = json_rpc::RudpClientTransport::connect(address)
            .await
            .map_err(transport_error)?;
        Ok(ClientSlot::Rudp(transport))
    })
}

/// UDP-Lite client.
///
/// # Errors
///
/// [`BindingError`] when `host` does not resolve or the facade `connect` fails.
#[uniffi::export]
pub fn connect_udplite(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    connect_address(&host, port, |address| async move {
        let transport = json_rpc::UdpLiteClientTransport::connect(address)
            .await
            .map_err(transport_error)?;
        Ok(ClientSlot::UdpLite(transport))
    })
}

/// DCCP client.
///
/// # Errors
///
/// [`BindingError`] when `host` does not resolve or the facade `connect` fails.
#[uniffi::export]
pub fn connect_dccp(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    connect_address(&host, port, |address| async move {
        let transport = json_rpc::DccpClientTransport::connect(address)
            .await
            .map_err(transport_error)?;
        Ok(ClientSlot::Dccp(transport))
    })
}

/// `WSU2` on UDP.
///
/// # Errors
///
/// [`BindingError`] when `host` does not resolve or the facade `connect` fails.
#[uniffi::export]
pub fn connect_ws_udp(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    connect_address(&host, port, |address| async move {
        let transport = json_rpc::WsUdpClientTransport::connect(address)
            .await
            .map_err(transport_error)?;
        Ok(ClientSlot::WsUdp(transport))
    })
}

/// `WSU2` on RTP.
///
/// # Errors
///
/// [`BindingError`] when `host` does not resolve or the facade `connect` fails.
#[uniffi::export]
pub fn connect_ws_rtp(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    connect_address(&host, port, |address| async move {
        let transport = json_rpc::WsRtpClientTransport::connect(address)
            .await
            .map_err(transport_error)?;
        Ok(ClientSlot::WsRtp(transport))
    })
}

/// `WSU2` on RUDP.
///
/// # Errors
///
/// [`BindingError`] when `host` does not resolve or the facade `connect` fails.
#[uniffi::export]
pub fn connect_ws_rudp(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    connect_address(&host, port, |address| async move {
        let transport = json_rpc::WsRudpClientTransport::connect(address)
            .await
            .map_err(transport_error)?;
        Ok(ClientSlot::WsRudp(transport))
    })
}

/// `WSU2` on UDP-Lite.
///
/// # Errors
///
/// [`BindingError`] when `host` does not resolve or the facade `connect` fails.
#[uniffi::export]
pub fn connect_ws_udplite(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    connect_address(&host, port, |address| async move {
        let transport = json_rpc::WsUdpLiteClientTransport::connect(address)
            .await
            .map_err(transport_error)?;
        Ok(ClientSlot::WsUdpLite(transport))
    })
}

/// `WSU2` on DCCP.
///
/// # Errors
///
/// [`BindingError`] when `host` does not resolve or the facade `connect` fails.
#[uniffi::export]
pub fn connect_ws_dccp(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    connect_address(&host, port, |address| async move {
        let transport = json_rpc::WsDccpClientTransport::connect(address)
            .await
            .map_err(transport_error)?;
        Ok(ClientSlot::WsDccp(transport))
    })
}

/// CoAP client.
///
/// # Errors
///
/// [`BindingError`] when `host` does not resolve or the facade `connect` fails.
#[uniffi::export]
pub fn connect_coap(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    connect_address(&host, port, |address| async move {
        let transport = json_rpc::CoapClientTransport::connect(address)
            .await
            .map_err(transport_error)?;
        Ok(ClientSlot::Coap(transport))
    })
}

/// `WSU2` on CoAP.
///
/// # Errors
///
/// [`BindingError`] when `host` does not resolve or the facade `connect` fails.
#[uniffi::export]
pub fn connect_ws_coap(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    connect_address(&host, port, |address| async move {
        let transport = json_rpc::WebSocketCoapClientTransport::connect(address)
            .await
            .map_err(transport_error)?;
        Ok(ClientSlot::WsCoap(transport))
    })
}

/// SCTP client.
///
/// # Errors
///
/// [`BindingError`] when `host` does not resolve or the facade `connect` fails.
/// On this machine the text is `SCTP is not available`.
#[uniffi::export]
pub fn connect_sctp(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    connect_address(&host, port, |address| async move {
        let transport = json_rpc::SctpClientTransport::connect(address)
            .await
            .map_err(transport_error)?;
        Ok(ClientSlot::Sctp(transport))
    })
}

/// `WSU2` on SCTP.
///
/// # Errors
///
/// [`BindingError`] when `host` does not resolve or the facade `connect` fails.
/// On this machine the text is `SCTP is not available`.
#[uniffi::export]
pub fn connect_ws_sctp(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    connect_address(&host, port, |address| async move {
        let transport = json_rpc::WsSctpClientTransport::connect(address)
            .await
            .map_err(transport_error)?;
        Ok(ClientSlot::WsSctp(transport))
    })
}

/// TLS client. ALPN is [`json_rpc::TLS_ALPN`].
///
/// # Errors
///
/// [`BindingError`] when PEM is empty, `host` does not resolve, or the facade
/// `connect` fails. Empty PEM is `empty PEM` before a socket.
#[uniffi::export]
pub fn connect_tls(
    host: String,
    port: u16,
    pem: Vec<u8>,
) -> Result<Arc<BoundClient>, BindingError> {
    connect_tls_family(host, port, pem, json_rpc::TLS_ALPN, false)
}

/// RFC 6455 on TLS. ALPN is `http/1.1`.
///
/// # Errors
///
/// [`BindingError`] when PEM is empty, `host` does not resolve, or the facade
/// `connect` fails. Empty PEM is `empty PEM` before a socket.
#[uniffi::export]
pub fn connect_ws_tls(
    host: String,
    port: u16,
    pem: Vec<u8>,
) -> Result<Arc<BoundClient>, BindingError> {
    connect_tls_family(host, port, pem, b"http/1.1", true)
}

/// QUIC client. ALPN is [`json_rpc::QUIC_ALPN`].
///
/// # Errors
///
/// [`BindingError`] when PEM is empty, `host` does not resolve, or the facade
/// `connect` fails. Empty PEM is `empty PEM` before `Endpoint::connect`.
#[uniffi::export]
pub fn connect_quic(
    host: String,
    port: u16,
    pem: Vec<u8>,
) -> Result<Arc<BoundClient>, BindingError> {
    connect_quic_family(host, port, pem, json_rpc::QUIC_ALPN, QuicFamily::Quic)
}

/// HTTP/3 client. ALPN is [`json_rpc::H3_ALPN`].
///
/// # Errors
///
/// [`BindingError`] when PEM is empty, `host` does not resolve, or the facade
/// `connect` fails. Empty PEM is `empty PEM` before `Endpoint::connect`.
#[uniffi::export]
pub fn connect_http3(
    host: String,
    port: u16,
    pem: Vec<u8>,
) -> Result<Arc<BoundClient>, BindingError> {
    connect_quic_family(host, port, pem, json_rpc::H3_ALPN, QuicFamily::Http3)
}

/// Project WebSocket envelope on QUIC. ALPN is [`json_rpc::WS_QUIC_ALPN`].
///
/// # Errors
///
/// [`BindingError`] when PEM is empty, `host` does not resolve, or the facade
/// `connect` fails. Empty PEM is `empty PEM` before `Endpoint::connect`.
#[uniffi::export]
pub fn connect_ws_quic(
    host: String,
    port: u16,
    pem: Vec<u8>,
) -> Result<Arc<BoundClient>, BindingError> {
    connect_quic_family(host, port, pem, json_rpc::WS_QUIC_ALPN, QuicFamily::WsQuic)
}

/// RFC 6455 after HTTP/3. ALPN is [`json_rpc::H3_ALPN`].
///
/// # Errors
///
/// [`BindingError`] when PEM is empty, `host` does not resolve, or the facade
/// `connect` fails. Empty PEM is `empty PEM` before `Endpoint::connect`.
#[uniffi::export]
pub fn connect_ws_http3(
    host: String,
    port: u16,
    pem: Vec<u8>,
) -> Result<Arc<BoundClient>, BindingError> {
    connect_quic_family(host, port, pem, json_rpc::H3_ALPN, QuicFamily::WsHttp3)
}

/// MQTT client. Without feature `mqtt` this returns [`json_rpc::MQTT_NOT_LINKED`].
///
/// # Errors
///
/// [`BindingError`] before a socket when feature `mqtt` is off, or when the
/// facade `connect` fails.
#[uniffi::export]
pub fn connect_mqtt(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    #[cfg(not(feature = "mqtt"))]
    {
        let _ = (host, port);
        Err(BindingError::FfiError(json_rpc::MQTT_NOT_LINKED.to_owned()))
    }
    #[cfg(feature = "mqtt")]
    {
        connect_address(&host, port, |address| async move {
            let transport = json_rpc::MqttClientTransport::connect(address)
                .await
                .map_err(transport_error)?;
            Ok(ClientSlot::Mqtt(transport))
        })
    }
}

/// `WSU2` on MQTT. Without feature `mqtt` this returns [`json_rpc::MQTT_NOT_LINKED`].
///
/// # Errors
///
/// [`BindingError`] before a socket when feature `mqtt` is off, or when the
/// facade `connect` fails.
#[uniffi::export]
pub fn connect_ws_mqtt(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    #[cfg(not(feature = "mqtt"))]
    {
        let _ = (host, port);
        Err(BindingError::FfiError(json_rpc::MQTT_NOT_LINKED.to_owned()))
    }
    #[cfg(feature = "mqtt")]
    {
        connect_address(&host, port, |address| async move {
            let transport = json_rpc::WebSocketMqttClientTransport::connect(address)
                .await
                .map_err(transport_error)?;
            Ok(ClientSlot::WsMqtt(transport))
        })
    }
}

/// AMQP client. Without feature `amqp` this returns [`json_rpc::AMQP_NOT_LINKED`].
///
/// # Errors
///
/// [`BindingError`] before a socket when feature `amqp` is off, or when the
/// facade `connect` fails.
#[uniffi::export]
pub fn connect_amqp(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    #[cfg(not(feature = "amqp"))]
    {
        let _ = (host, port);
        Err(BindingError::FfiError(json_rpc::AMQP_NOT_LINKED.to_owned()))
    }
    #[cfg(feature = "amqp")]
    {
        connect_address(&host, port, |address| async move {
            let transport = json_rpc::AmqpClientTransport::connect(address)
                .await
                .map_err(transport_error)?;
            Ok(ClientSlot::Amqp(transport))
        })
    }
}

/// `WSU2` on AMQP. Without feature `amqp` this returns [`json_rpc::AMQP_NOT_LINKED`].
///
/// # Errors
///
/// [`BindingError`] before a socket when feature `amqp` is off, or when the
/// facade `connect` fails.
#[uniffi::export]
pub fn connect_ws_amqp(host: String, port: u16) -> Result<Arc<BoundClient>, BindingError> {
    #[cfg(not(feature = "amqp"))]
    {
        let _ = (host, port);
        Err(BindingError::FfiError(json_rpc::AMQP_NOT_LINKED.to_owned()))
    }
    #[cfg(feature = "amqp")]
    {
        connect_address(&host, port, |address| async move {
            let transport = json_rpc::WebSocketAmqpClientTransport::connect(address)
                .await
                .map_err(transport_error)?;
            Ok(ClientSlot::WsAmqp(transport))
        })
    }
}

/// SRT client. `passphrase` is the facade `connect` password.
///
/// Without feature `srt` this returns the text of [`json_rpc::srt_unavailable`].
///
/// # Errors
///
/// [`BindingError`] before a socket when feature `srt` is off, or when the
/// facade `connect` fails.
#[uniffi::export]
pub fn connect_srt(
    host: String,
    port: u16,
    passphrase: String,
) -> Result<Arc<BoundClient>, BindingError> {
    #[cfg(not(feature = "srt"))]
    {
        let _ = (host, port, passphrase);
        Err(BindingError::FfiError(srt_reason()))
    }
    #[cfg(feature = "srt")]
    {
        connect_address(&host, port, |address| async move {
            let transport = json_rpc::SrtClientTransport::connect(address, &passphrase)
                .await
                .map_err(transport_error)?;
            Ok(ClientSlot::Srt(transport))
        })
    }
}

/// `WSU2` on SRT. `passphrase` is the facade `connect` password.
///
/// Without feature `srt` this returns the text of [`json_rpc::srt_unavailable`].
///
/// # Errors
///
/// [`BindingError`] before a socket when feature `srt` is off, or when the
/// facade `connect` fails.
#[uniffi::export]
pub fn connect_ws_srt(
    host: String,
    port: u16,
    passphrase: String,
) -> Result<Arc<BoundClient>, BindingError> {
    #[cfg(not(feature = "srt"))]
    {
        let _ = (host, port, passphrase);
        Err(BindingError::FfiError(srt_reason()))
    }
    #[cfg(feature = "srt")]
    {
        connect_address(&host, port, |address| async move {
            let transport = json_rpc::WsSrtClientTransport::connect(address, &passphrase)
                .await
                .map_err(transport_error)?;
            Ok(ClientSlot::WsSrt(transport))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failure(result: Result<Arc<BoundClient>, BindingError>) -> String {
        match result {
            Ok(_) => panic!("connect returned a client"),
            Err(error) => error.to_string(),
        }
    }

    #[test]
    fn feature_off_broker_connects_stop_before_a_socket() {
        let host = "127.0.0.1".to_owned();
        assert_eq!(
            failure(connect_mqtt(host.clone(), 9)),
            json_rpc::MQTT_NOT_LINKED
        );
        assert_eq!(
            failure(connect_ws_mqtt(host.clone(), 9)),
            json_rpc::MQTT_NOT_LINKED
        );
        assert_eq!(
            failure(connect_amqp(host.clone(), 9)),
            json_rpc::AMQP_NOT_LINKED
        );
        assert_eq!(
            failure(connect_ws_amqp(host.clone(), 9)),
            json_rpc::AMQP_NOT_LINKED
        );
        let expected = json_rpc::srt_unavailable().expect("srt off");
        assert_eq!(
            expected,
            "libsrt is not linked; json-rpc-datagram was built without feature srt"
        );
        assert_eq!(
            failure(connect_srt(host.clone(), 9, String::new())),
            expected
        );
        assert_eq!(failure(connect_ws_srt(host, 9, String::new())), expected);
    }

    #[test]
    fn connect_sctp_reports_that_sctp_is_not_available() {
        assert_eq!(
            failure(connect_sctp("127.0.0.1".to_owned(), 9)),
            "SCTP is not available"
        );
        assert_eq!(
            failure(connect_ws_sctp("127.0.0.1".to_owned(), 9)),
            "SCTP is not available"
        );
    }

    #[test]
    fn empty_pem_is_rejected_before_a_socket() {
        let host = "127.0.0.1".to_owned();
        let pem = Vec::new();
        for result in [
            connect_tls(host.clone(), 9, pem.clone()),
            connect_ws_tls(host.clone(), 9, pem.clone()),
            connect_quic(host.clone(), 9, pem.clone()),
            connect_http3(host.clone(), 9, pem.clone()),
            connect_ws_quic(host.clone(), 9, pem.clone()),
            connect_ws_http3(host, 9, pem),
        ] {
            assert_eq!(failure(result), "empty PEM");
        }
    }
}
