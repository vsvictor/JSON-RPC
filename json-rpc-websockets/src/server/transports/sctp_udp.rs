//! Userspace `sctp` listener.
//!
//! The kernel listener stays in `sctp`. This accept loop runs only when
//! `IPPROTO_SCTP` does not open. One user record is one JSON document.
//! `ws-sctp` does not use this listener.

use std::{
    io,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use json_rpc_tcp::{UdpSctpListener, drive_framed};
use json_rpc_transport::{
    AcceptHook, CancellationToken, JsonRpcProtocol, SessionProtocol, SessionSet, TransportContext,
    spawn_session,
};
use tokio::task::JoinHandle;

use crate::sctp_frame::SctpJsonCodec;
use crate::server::RunningWs;

/// A running userspace `sctp` listener.
pub struct RunningSctpUdp {
    inner: RunningWs,
}

impl RunningSctpUdp {
    /// Address the UDP socket is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr()
    }

    /// Stop accepting and wait until open associations finish.
    pub async fn shutdown(self) {
        self.inner.shutdown().await;
    }

    /// How long [`Self::shutdown`] waits before it aborts open associations.
    pub fn set_shutdown_deadline(&mut self, deadline: std::time::Duration) {
        self.inner.set_shutdown_deadline(deadline);
    }
}

/// Accept userspace `sctp` sessions until [`RunningSctpUdp::shutdown`].
///
/// # Errors
///
/// [`io::Error`] when the UDP socket does not bind.
pub async fn serve_sctp_udp<P>(addr: SocketAddr, protocol: Arc<P>) -> io::Result<RunningSctpUdp>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let listener = UdpSctpListener::bind(addr).await?;
    let local_addr = listener.local_addr();
    let stop = CancellationToken::new();
    let task_stop = stop.clone();
    let sessions = SessionSet::new();
    let task_sessions = sessions.clone();
    let task = tokio::spawn(async move {
        accept_loop(listener, protocol, task_stop, task_sessions).await;
    });
    Ok(RunningSctpUdp {
        inner: RunningWs::start(local_addr, stop, task, sessions),
    })
}

async fn accept_loop<P>(
    listener: UdpSctpListener,
    protocol: Arc<P>,
    stop: CancellationToken,
    sessions: SessionSet,
) where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let hook = AcceptHook::empty();
    let ids = Arc::new(AtomicU64::new(1));
    let mut tasks = Vec::new();
    loop {
        tasks.retain(|task: &JoinHandle<()>| !task.is_finished());
        let accepted = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            accepted = listener.accept() => accepted,
        };
        let Ok(stream) = accepted else {
            break;
        };
        let lease = match hook.lease() {
            Ok(lease) => lease,
            Err(_) => {
                drop(stream);
                continue;
            }
        };
        let (read, write) = stream.into_split();
        let protocol = Arc::clone(&protocol);
        let stop = stop.clone();
        let id = ids.fetch_add(1, Ordering::Relaxed);
        let context = TransportContext {
            transport: "sctp".to_owned(),
            connection_id: format!("sctp-{id}"),
        };
        tasks.push(spawn_session(&sessions, async move {
            let _lease = lease;
            drive_framed(read, write, SctpJsonCodec, protocol, context, stop).await;
        }));
    }
    for task in tasks {
        let _ = task.await;
    }
}
