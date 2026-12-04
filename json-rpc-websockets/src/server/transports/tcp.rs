//! `ws-tcp` listener. Frames are the project envelope, not an HTTP Upgrade.

use std::{net::SocketAddr, sync::Arc};

use json_rpc_tcp::{PlainTcp, RunningTcp, serve_framed};
use json_rpc_transport::{JsonRpcProtocol, SessionProtocol};
use tokio::net::TcpListener;

use crate::envelope::EnvelopeCodec;

/// A running `ws-tcp` listener.
pub struct RunningWsTcp {
    inner: RunningTcp,
}

impl RunningWsTcp {
    /// Address the listener is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr()
    }

    /// Stop accepting and wait until open connections finish their close.
    pub async fn shutdown(self) {
        self.inner.shutdown().await;
    }

    /// How long [`Self::shutdown`] waits before it aborts open connections.
    pub fn set_shutdown_deadline(&mut self, deadline: std::time::Duration) {
        self.inner.set_shutdown_deadline(deadline);
    }
}

/// Accept `ws-tcp` connections until [`RunningWsTcp::shutdown`].
///
/// # Errors
///
/// Returns the socket error when the listener has no local address.
pub fn serve_ws_tcp<P>(listener: TcpListener, protocol: Arc<P>) -> std::io::Result<RunningWsTcp>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let inner = serve_framed(listener, protocol, EnvelopeCodec, PlainTcp, "ws-tcp")?;
    Ok(RunningWsTcp { inner })
}
