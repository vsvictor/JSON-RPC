//! Userspace `sctp` and `ws-sctp` listeners.
//!
//! The kernel listener stays in `sctp` and `ws-sctp`. This accept loop binds
//! the same port beside that socket, and it is the only listener when
//! `IPPROTO_SCTP` does not bind. One user record is one JSON document
//! on `sctp`, or one `WSU2` frame on `ws-sctp`. That frame is not RFC 6455.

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

use crate::envelope::EnvelopeCodec;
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

/// A running userspace `ws-sctp` listener.
pub struct RunningWsSctpUdp {
    inner: RunningWs,
}

impl RunningWsSctpUdp {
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
        accept_loop(listener, protocol, task_stop, task_sessions, Body::Json).await;
    });
    Ok(RunningSctpUdp {
        inner: RunningWs::start(local_addr, stop, task, sessions),
    })
}

/// Accept userspace `ws-sctp` sessions until [`RunningWsSctpUdp::shutdown`].
///
/// Each user record is one [`EnvelopeCodec`] frame.
///
/// # Errors
///
/// [`io::Error`] when the UDP socket does not bind.
pub async fn serve_ws_sctp_udp<P>(
    addr: SocketAddr,
    protocol: Arc<P>,
) -> io::Result<RunningWsSctpUdp>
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
        accept_loop(
            listener,
            protocol,
            task_stop,
            task_sessions,
            Body::WebSocket,
        )
        .await;
    });
    Ok(RunningWsSctpUdp {
        inner: RunningWs::start(local_addr, stop, task, sessions),
    })
}

#[derive(Clone, Copy)]
enum Body {
    Json,
    WebSocket,
}

async fn accept_loop<P>(
    listener: UdpSctpListener,
    protocol: Arc<P>,
    stop: CancellationToken,
    sessions: SessionSet,
    body: Body,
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
        let name = match body {
            Body::Json => "sctp",
            Body::WebSocket => "ws-sctp",
        };
        let context = TransportContext {
            transport: name.to_owned(),
            connection_id: format!("{name}-{id}"),
        };
        tasks.push(spawn_session(&sessions, async move {
            let _lease = lease;
            match body {
                Body::Json => {
                    drive_framed(read, write, SctpJsonCodec, protocol, context, stop).await;
                }
                Body::WebSocket => {
                    drive_framed(read.bare(), write, EnvelopeCodec, protocol, context, stop).await;
                }
            }
        }));
    }
    for task in tasks {
        let _ = task.await;
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use json_rpc_tcp::{ConnectionFraming, UdpSctpListener, UdpSctpStream};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use crate::envelope::EnvelopeCodec;

    #[tokio::test]
    async fn userspace_ws_record_starts_with_wsu2_and_raw_json_is_not_a_frame() {
        let listener = UdpSctpListener::bind("127.0.0.1:0".parse::<SocketAddr>().unwrap())
            .await
            .unwrap();
        let address = listener.local_addr();
        let frame = EnvelopeCodec
            .encode_document(br#"{"jsonrpc":"2.0","method":"echo","id":1}"#)
            .unwrap();
        assert!(frame.starts_with(b"WSU2"));
        let expect = frame.clone();
        let accepted = tokio::spawn(async move {
            let server = listener.accept().await.unwrap();
            let (read, _write) = server.into_split();
            let mut read = read.bare();
            let mut got = vec![0_u8; expect.len()];
            read.read_exact(&mut got).await.unwrap();
            got
        });
        let client = UdpSctpStream::connect(address).await.unwrap();
        let (_client_read, mut client_write) = client.into_split();
        client_write.write_all(&frame).await.unwrap();
        let got = accepted.await.unwrap();
        assert!(got.starts_with(b"WSU2"));
        assert_eq!(got, frame);

        let mut raw = br#"{"jsonrpc":"2.0","method":"echo","id":1,"params":["no"]}"#.to_vec();
        let rejected = EnvelopeCodec.decode(&mut raw);
        assert!(rejected.is_err(), "{rejected:?}");
        assert!(!raw.starts_with(b"WSU2"));
    }
}
