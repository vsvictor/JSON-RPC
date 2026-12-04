//! `sctp` and `ws-sctp` listeners.
//!
//! Each listener accepts separate associations. One-to-one uses `accept`.
//! One-to-many uses `recvmsg`. `sctp` carries one JSON document per user
//! record. `ws-sctp` carries one `WSU2` frame in that record. A record is
//! not an RFC 6455 frame.

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use json_rpc_tcp::{SctpListener, drive_framed};
use json_rpc_transport::{
    AcceptHook, CancellationToken, JsonRpcProtocol, SessionProtocol, SessionSet, TransportContext,
    spawn_session,
};
use tokio::task::JoinHandle;

use crate::envelope::EnvelopeCodec;
use crate::sctp_frame::{RecordRead, RecordWrite, SctpJsonCodec};
use crate::server::RunningWs;

/// A running `sctp` listener.
pub struct RunningSctp {
    inner: RunningWs,
}

impl RunningSctp {
    /// Address the listener is bound to.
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

/// A running `ws-sctp` listener.
pub struct RunningWsSctp {
    inner: RunningWs,
}

impl RunningWsSctp {
    /// Address the listener is bound to.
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

/// Accept `sctp` sessions until [`RunningSctp::shutdown`].
///
/// [`JsonRpcProtocol::session_opened`] runs before the first record.
pub fn serve_sctp<P>(listener: SctpListener, protocol: Arc<P>) -> RunningSctp
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    serve_sctp_with_hook(listener, protocol, AcceptHook::empty())
}

/// [`serve_sctp`] with an accept hook. The hook runs after the association is accepted.
pub fn serve_sctp_with_hook<P>(
    listener: SctpListener,
    protocol: Arc<P>,
    hook: AcceptHook,
) -> RunningSctp
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    RunningSctp {
        inner: spawn(listener, protocol, "sctp", Frame::Raw, hook),
    }
}

/// Accept `ws-sctp` sessions until [`RunningWsSctp::shutdown`].
///
/// Each record is one [`EnvelopeCodec`] frame.
pub fn serve_ws_sctp<P>(listener: SctpListener, protocol: Arc<P>) -> RunningWsSctp
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    serve_ws_sctp_with_hook(listener, protocol, AcceptHook::empty())
}

/// [`serve_ws_sctp`] with an accept hook. The hook runs after the association is accepted.
pub fn serve_ws_sctp_with_hook<P>(
    listener: SctpListener,
    protocol: Arc<P>,
    hook: AcceptHook,
) -> RunningWsSctp
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    RunningWsSctp {
        inner: spawn(listener, protocol, "ws-sctp", Frame::WebSocket, hook),
    }
}

#[derive(Clone, Copy)]
enum Frame {
    Raw,
    WebSocket,
}

fn spawn<P>(
    listener: SctpListener,
    protocol: Arc<P>,
    name: &'static str,
    frame: Frame,
    hook: AcceptHook,
) -> RunningWs
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let local_addr = listener.local_addr();
    let stop = CancellationToken::new();
    let task_stop = stop.clone();
    let sessions = SessionSet::new();
    let task_sessions = sessions.clone();
    let task = tokio::spawn(async move {
        accept_loop(listener, protocol, task_stop, name, frame, hook, task_sessions).await;
    });
    RunningWs::start(local_addr, stop, task, sessions)
}

async fn accept_loop<P>(
    listener: SctpListener,
    protocol: Arc<P>,
    stop: CancellationToken,
    name: &'static str,
    frame: Frame,
    hook: AcceptHook,
    sessions: SessionSet,
) where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let ids = Arc::new(AtomicU64::new(1));
    let mut tasks = Vec::new();
    loop {
        tasks.retain(|task: &JoinHandle<()>| !task.is_finished());
        let accepted = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            accepted = listener.accept_session() => accepted,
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
            transport: name.to_owned(),
            connection_id: format!("{name}-{id}"),
        };
        tasks.push(spawn_session(&sessions, async move {
            let _lease = lease;
            match frame {
                Frame::Raw => {
                    drive_framed(
                        RecordRead::prefixed(read, None),
                        RecordWrite::new(write),
                        SctpJsonCodec,
                        protocol,
                        context,
                        stop,
                    )
                    .await;
                }
                Frame::WebSocket => {
                    drive_framed(
                        RecordRead::bytes(read, None),
                        RecordWrite::new(write),
                        EnvelopeCodec,
                        protocol,
                        context,
                        stop,
                    )
                    .await;
                }
            }
        }));
    }
    for task in tasks {
        let _ = task.await;
    }
}
