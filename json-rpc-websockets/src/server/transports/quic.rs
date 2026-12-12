//! `ws-quic` listener. One bidirectional stream is one `WSU2` session.

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use json_rpc_quic::QUIC_NO_ERROR;
use json_rpc_tcp::drive_framed;
use json_rpc_transport::{
    CancellationToken, JsonRpcProtocol, SessionProtocol, SessionSet, TransportContext,
    spawn_session,
};
use json_rpc_quic::{Endpoint, VarInt};
use tokio::task::JoinHandle;

use crate::envelope::EnvelopeCodec;
use crate::server::RunningWs;

/// A running `ws-quic` listener.
pub struct RunningWsQuic {
    inner: RunningWs,
}

impl RunningWsQuic {
    /// Address the endpoint is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr()
    }

    /// Stop accepting and wait until the endpoint is idle.
    pub async fn shutdown(self) {
        self.inner.shutdown().await;
    }

    /// How long [`Self::shutdown`] waits before it aborts open sessions.
    pub fn set_shutdown_deadline(&mut self, deadline: std::time::Duration) {
        self.inner.set_shutdown_deadline(deadline);
    }
}

/// Accept `ws-quic` sessions until [`RunningWsQuic::shutdown`].
///
/// `endpoint` was built with [`json_rpc_quic::apply_quic_profile`] and ALPN
/// `json-rpc-ws`. Each bidirectional stream is one ordered session.
///
/// # Errors
///
/// Returns the socket error when the endpoint has no local address.
pub fn serve_ws_quic<P>(endpoint: Endpoint, protocol: Arc<P>) -> std::io::Result<RunningWsQuic>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let local_addr = endpoint.local_addr()?;
    let stop = CancellationToken::new();
    let task_stop = stop.clone();
    let sessions = SessionSet::new();
    let task_sessions = sessions.clone();
    let task = tokio::spawn(async move {
        accept_quic(endpoint, protocol, task_stop, task_sessions).await;
    });
    Ok(RunningWsQuic {
        inner: RunningWs::start(local_addr, stop, task, sessions),
    })
}

async fn accept_quic<P>(
    endpoint: Endpoint,
    protocol: Arc<P>,
    stop: CancellationToken,
    sessions: SessionSet,
) where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let ids = Arc::new(AtomicU64::new(1));
    let mut tasks = Vec::new();
    loop {
        tasks.retain(|task: &JoinHandle<()>| !task.is_finished());
        let incoming = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            incoming = endpoint.accept() => incoming,
        };
        let Some(incoming) = incoming else {
            break;
        };
        let protocol = Arc::clone(&protocol);
        let stop = stop.clone();
        let ids = Arc::clone(&ids);
        let task_sessions = sessions.clone();
        tasks.push(spawn_session(&sessions, async move {
            if let Ok(connecting) = incoming.accept()
                && let Ok(connection) = connecting.await
            {
                serve_connection(connection, protocol, stop, ids, task_sessions).await;
            }
        }));
    }
    for task in tasks {
        let _ = task.await;
    }
    endpoint.close(VarInt::from_u32(QUIC_NO_ERROR), b"server shutdown");
    endpoint.wait_idle().await;
}

async fn serve_connection<P>(
    connection: json_rpc_quic::Connection,
    protocol: Arc<P>,
    stop: CancellationToken,
    ids: Arc<AtomicU64>,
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
            accepted = connection.accept_bi() => accepted,
        };
        let Ok((send, recv)) = accepted else {
            break;
        };
        let protocol = Arc::clone(&protocol);
        let stop = stop.clone();
        let id = ids.fetch_add(1, Ordering::Relaxed);
        tasks.push(spawn_session(&sessions, async move {
            let context = TransportContext {
                transport: "ws-quic".to_owned(),
                connection_id: format!("ws-quic-{id}"),
            };
            drive_framed(recv, send, EnvelopeCodec, protocol, context, stop).await;
        }));
    }
    for task in tasks {
        let _ = task.await;
    }
    connection.close(VarInt::from_u32(QUIC_NO_ERROR), b"");
}
