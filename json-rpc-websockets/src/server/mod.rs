//! WebSocket servers.

use std::net::SocketAddr;

use json_rpc_transport::CancellationToken;
use tokio::task::JoinHandle;

pub mod transports;

pub(crate) struct RunningWs {
    local_addr: SocketAddr,
    stop: CancellationToken,
    task: Option<JoinHandle<()>>,
}

impl RunningWs {
    pub(crate) fn start(
        local_addr: SocketAddr,
        stop: CancellationToken,
        task: JoinHandle<()>,
    ) -> Self {
        Self {
            local_addr,
            stop,
            task: Some(task),
        }
    }

    pub(crate) fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub(crate) async fn shutdown(mut self) {
        self.stop.cancel();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for RunningWs {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
