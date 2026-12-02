//! Client and server transport contracts.

mod client_transport;
mod framing;
mod server_transport;
mod session;

pub use client_transport::{
    ClientTransportFuture, ControlFuture, ExchangeFuture, InboundFuture, InboundMessage,
    RpcClientTransport, TransportError,
};
pub use framing::{FrameBoundary, LineFraming, StreamFraming};
pub use server_transport::{JsonRpcProtocol, ProtocolFuture, ServerLimits, TransportContext};
pub use session::{
    CancellationToken, Egress, EgressClosed, MessageFlow, RuntimeMetrics, RuntimeMetricsSnapshot,
    STREAM_BUFFER, SessionFuture, SessionProtocol,
};
