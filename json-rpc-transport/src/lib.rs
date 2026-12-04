//! Client and server transport contracts.

mod admission;
mod client_transport;
mod framing;
mod server_transport;
mod session;

pub use admission::{
    SHUTDOWN_DEADLINE, AcceptHook, AcceptHookError, AdmittedSession, AssociationLease,
    AssociationPermit, SessionSet, shutdown_listener, spawn_session,
};
pub use client_transport::{
    ClientTransportFuture, ControlFuture, ExchangeFuture, InboundFuture, InboundMessage,
    RpcClientTransport, SessionObserveFuture, SessionObserver, TransportError,
};
pub use framing::{FrameBoundary, LineFraming, StreamFraming};
pub use server_transport::{JsonRpcProtocol, ProtocolFuture, ServerLimits, TransportContext};
pub use session::{
    CancellationToken, Egress, EgressClosed, MessageFlow, RuntimeMetrics, RuntimeMetricsSnapshot,
    STREAM_BUFFER, SessionFuture, SessionProtocol,
};
