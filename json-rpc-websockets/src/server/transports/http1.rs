//! `ws-http1` listener. `axum` answers the HTTP upgrade.

use std::{
    future::ready,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use axum::{Router, extract::ws::WebSocketUpgrade, routing::get};
use json_rpc_core::MAX_MESSAGE_BYTES;
use json_rpc_tcp::{LineCodec, drive_framed};
use json_rpc_transport::{
    CancellationToken, JsonRpcProtocol, SessionProtocol, SessionSet, TransportContext,
};
use tokio::net::TcpListener;

use crate::rfc6455::attach_axum;
use crate::server::RunningWs;

/// A running `ws-http1` listener.
pub struct RunningWsHttp1 {
    inner: RunningWs,
}

impl RunningWsHttp1 {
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

/// Accept RFC 6455 connections on HTTP/1 until [`RunningWsHttp1::shutdown`].
///
/// `axum` performs the upgrade. The framed pump then runs on the WebSocket
/// messages. The socket keeps Tokio's defaults; the TCP profile belongs to
/// `tcp`, `tls`, and `ws-tcp`.
///
/// # Errors
///
/// Returns the socket error when the listener has no local address.
pub fn serve_ws_http1<P>(listener: TcpListener, protocol: Arc<P>) -> std::io::Result<RunningWsHttp1>
where
    P: SessionProtocol + JsonRpcProtocol + 'static,
{
    let local_addr = listener.local_addr()?;
    let stop = CancellationToken::new();
    let task_stop = stop.clone();
    let connections = Arc::new(AtomicU64::new(1));
    let app = Router::new().route(
        "/",
        get(move |upgrade: WebSocketUpgrade| {
            let protocol = Arc::clone(&protocol);
            let stop = task_stop.clone();
            let connections = Arc::clone(&connections);
            ready(
                upgrade
                    .max_message_size(MAX_MESSAGE_BYTES)
                    .max_frame_size(MAX_MESSAGE_BYTES)
                    .write_buffer_size(0)
                    .on_upgrade(move |socket| async move {
                        let id = connections.fetch_add(1, Ordering::Relaxed);
                        let (read, write) = attach_axum(socket);
                        let context = TransportContext {
                            transport: "ws-http1".to_owned(),
                            connection_id: format!("ws-http1-{id}"),
                        };
                        drive_framed(read, write, LineCodec, protocol, context, stop).await;
                    }),
            )
        }),
    );
    let shutdown = stop.clone();
    let sessions = SessionSet::new();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app.into_make_service())
            .with_graceful_shutdown(async move {
                shutdown.cancelled().await;
            })
            .await;
    });
    Ok(RunningWsHttp1 {
        inner: RunningWs::start(local_addr, stop, task, sessions),
    })
}
