//! Public facade.

pub use json_rpc_client::{
    BatchElement, CallEvent, ClientLimits, ClientLivenessConfig, ClientMetricsSnapshot,
    ReconnectPolicy, ReconnectSupervisor, RpcClient, RpcClientConfig, RpcClientError,
};
pub use json_rpc_core::*;
pub use json_rpc_datagram::{
    DCCP_UNAVAILABLE, DccpClientTransport, RtpClientTransport, RudpClientTransport,
    UDP_LITE_UNAVAILABLE, UdpClientTransport, UdpLiteClientTransport, UdpLiteConfig,
    WsDccpClientTransport, WsRtpClientTransport, WsRudpClientTransport, WsUdpClientTransport,
    WsUdpLiteClientTransport, srt_unavailable,
};
pub use json_rpc_iot::{
    AMQP_NOT_LINKED, AmqpConfig, CoapClientTransport, MQTT_NOT_LINKED, MqttConfig,
    WebSocketCoapClientTransport,
};
#[cfg(feature = "amqp")]
pub use json_rpc_iot::{AmqpClientTransport, WebSocketAmqpClientTransport};
#[cfg(feature = "mqtt")]
pub use json_rpc_iot::{MqttClientTransport, WebSocketMqttClientTransport};
pub use json_rpc_quic::{
    Endpoint, H3_ALPN, Http3ClientTransport, QUIC_ALPN, QuicClientTransport, QuicClientTrust,
    QuicProfile, WS_QUIC_ALPN, apply_quic_profile,
};
pub use json_rpc_runtime::{
    ListenError, ListenHandle, ListenPlan, PreparedCrypto, TransportKind, listen, prepare_pem,
};
pub use json_rpc_server::{
    AckSink, RegistrationError, RpcServer, ServerDispatcherBuilder, StreamOut, StreamSink,
};
pub use json_rpc_tcp::{
    Http1ClientTransport, TLS_ALPN, TcpClientTransport, TcpCongestion, TcpProfile,
    TlsClientTransport, sctp_unavailable,
};
pub use json_rpc_transport::{
    CancellationToken, Egress, EgressClosed, InboundFuture, JsonRpcProtocol, MessageFlow,
    ProtocolFuture, RpcClientTransport, ServerLimits, SessionFuture, SessionObserver,
    SessionProtocol, TransportContext, TransportError,
};
pub use json_rpc_websockets::{
    SctpClientTransport, WsHttp1ClientTransport, WsHttp3ClientTransport, WsQuicClientTransport,
    WsSctpClientTransport, WsTcpClientTransport, WsTlsClientTransport,
};
#[cfg(feature = "srt")]
pub use json_rpc_websockets::{SrtClientTransport, WsSrtClientTransport};

/// Client types, including the compatibility alias [`client::TransportLimits`].
pub mod client {
    pub use json_rpc_client::*;
}

/// Server types, including the compatibility alias [`server::TransportLimits`].
pub mod server {
    pub use json_rpc_server::*;
}
