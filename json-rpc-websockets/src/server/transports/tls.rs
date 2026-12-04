//! `ws-tls` listener. rustls accepts the socket, then `tokio-tungstenite`
//! answers the WebSocket handshake.

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use json_rpc_tcp::{LineCodec, drive_framed};
use json_rpc_transport::{
    CancellationToken, JsonRpcProtocol, SessionProtocol, SessionSet, TransportContext,
    spawn_session,
};
use tokio::{net::TcpListener, task::JoinHandle};

use crate::rfc6455::{attach_tungstenite, ws_config};
use crate::server::RunningWs;

/// A running `ws-tls` listener.
pub struct RunningWsTls {
    inner: RunningWs,
}

impl RunningWsTls {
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

/// Accept RFC 6455 connections on TLS until [`RunningWsTls::shutdown`].
///
/// `acceptor` carries the certificate and ALPN. The WebSocket handshake is
/// `accept_async`. The socket keeps Tokio's defaults; the TCP profile belongs
/// to `tcp`, `tls`, and `ws-tcp`.
///
/// # Errors
///
/// Returns the socket error when the listener has no local address.
pub fn serve_ws_tls<P>(
    listener: TcpListener,
    protocol: Arc<P>,
    acceptor: tokio_rustls::TlsAcceptor,
) -> std::io::Result<RunningWsTls>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let local_addr = listener.local_addr()?;
    let stop = CancellationToken::new();
    let task_stop = stop.clone();
    let sessions = SessionSet::new();
    let task_sessions = sessions.clone();
    let task = tokio::spawn(async move {
        accept_ws_tls(listener, protocol, acceptor, task_stop, task_sessions).await;
    });
    Ok(RunningWsTls {
        inner: RunningWs::start(local_addr, stop, task, sessions),
    })
}

async fn accept_ws_tls<P>(
    listener: TcpListener,
    protocol: Arc<P>,
    acceptor: tokio_rustls::TlsAcceptor,
    stop: CancellationToken,
    sessions: SessionSet,
) where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let connections = AtomicU64::new(1);
    let mut tasks = Vec::new();
    loop {
        tasks.retain(|task: &JoinHandle<()>| !task.is_finished());
        let accepted = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            accepted = listener.accept() => accepted,
        };
        let Ok((stream, _)) = accepted else {
            break;
        };
        let protocol = Arc::clone(&protocol);
        let acceptor = acceptor.clone();
        let stop = stop.clone();
        let id = connections.fetch_add(1, Ordering::Relaxed);
        tasks.push(spawn_session(&sessions, async move {
            let Ok(tls) = acceptor.accept(stream).await else {
                return;
            };
            let Ok(socket) =
                tokio_tungstenite::accept_async_with_config(tls, Some(ws_config())).await
            else {
                return;
            };
            let (read, write) = attach_tungstenite(socket);
            let context = TransportContext {
                transport: "ws-tls".to_owned(),
                connection_id: format!("ws-tls-{id}"),
            };
            drive_framed(read, write, LineCodec, protocol, context, stop).await;
        }));
    }
    for task in tasks {
        let _ = task.await;
    }
}
