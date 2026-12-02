//! `srt` and `ws-srt` listeners.
//!
//! One listener reads `SRTO_STREAMID` after accept. An empty id and
//! `json-rpc/srt/1` carry one JSON document per libsrt message.
//! `json-rpc/ws-srt/1` carries one `WSU2` frame. Any other id closes only
//! that socket.

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use json_rpc_datagram::{SrtApplication, SrtListener};
use json_rpc_tcp::drive_framed;
use json_rpc_transport::{CancellationToken, JsonRpcProtocol, SessionProtocol, TransportContext};
use tokio::task::JoinHandle;

use crate::envelope::EnvelopeCodec;
use crate::server::RunningWs;
use crate::srt_frame::{MessageRead, MessageWrite, SrtJsonCodec};

/// A running listener that accepts both `srt` and `ws-srt`.
pub struct RunningSrt {
    inner: RunningWs,
}

impl RunningSrt {
    /// Address the listener is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr()
    }

    /// Stop accepting and wait until open connections finish.
    pub async fn shutdown(self) {
        self.inner.shutdown().await;
    }
}

/// A running listener that accepts both `srt` and `ws-srt`.
pub struct RunningWsSrt {
    inner: RunningWs,
}

impl RunningWsSrt {
    /// Address the listener is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr()
    }

    /// Stop accepting and wait until open connections finish.
    pub async fn shutdown(self) {
        self.inner.shutdown().await;
    }
}

/// Accept `srt` and `ws-srt` sessions until [`RunningSrt::shutdown`].
///
/// The stream id selects the frame. [`JsonRpcProtocol::session_opened`] runs
/// before the first frame of an accepted id.
pub fn serve_srt<P>(listener: SrtListener, protocol: Arc<P>) -> RunningSrt
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    RunningSrt {
        inner: spawn(listener, protocol),
    }
}

/// Accept `srt` and `ws-srt` sessions until [`RunningWsSrt::shutdown`].
///
/// This is the same listener as [`serve_srt`]. The stream id selects the frame.
pub fn serve_ws_srt<P>(listener: SrtListener, protocol: Arc<P>) -> RunningWsSrt
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    RunningWsSrt {
        inner: spawn(listener, protocol),
    }
}

fn spawn<P>(listener: SrtListener, protocol: Arc<P>) -> RunningWs
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let local_addr = listener.local_addr();
    let stop = CancellationToken::new();
    let task_stop = stop.clone();
    let task = tokio::spawn(async move {
        accept_loop(listener, protocol, task_stop).await;
    });
    RunningWs::start(local_addr, stop, task)
}

async fn accept_loop<P>(listener: SrtListener, protocol: Arc<P>, stop: CancellationToken)
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let ids = Arc::new(AtomicU64::new(1));
    let mut tasks = Vec::new();
    loop {
        tasks.retain(|task: &JoinHandle<()>| !task.is_finished());
        let accepted = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            accepted = listener.accept() => accepted,
        };
        let Ok(accepted) = accepted else {
            break;
        };
        let Some(application) = SrtApplication::from_stream_id(accepted.stream_id()) else {
            drop(accepted);
            continue;
        };
        let (read, write) = accepted.into_split();
        let protocol = Arc::clone(&protocol);
        let stop = stop.clone();
        let id = ids.fetch_add(1, Ordering::Relaxed);
        tasks.push(tokio::spawn(async move {
            match application {
                SrtApplication::Raw => {
                    drive_framed(
                        MessageRead::prefixed(read, None),
                        MessageWrite::new(write),
                        SrtJsonCodec,
                        protocol,
                        context("srt", id),
                        stop,
                    )
                    .await;
                }
                SrtApplication::WebSocket => {
                    drive_framed(
                        MessageRead::bytes(read, None),
                        MessageWrite::new(write),
                        EnvelopeCodec,
                        protocol,
                        context("ws-srt", id),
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

fn context(transport: &str, id: u64) -> TransportContext {
    TransportContext {
        transport: transport.to_owned(),
        connection_id: format!("{transport}-{id}"),
    }
}
