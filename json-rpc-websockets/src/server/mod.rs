//! WebSocket servers.

use std::{net::SocketAddr, time::Duration};

use json_rpc_transport::{
    CancellationToken, SHUTDOWN_DEADLINE, SessionSet, shutdown_listener,
};
use tokio::task::JoinHandle;

pub mod transports;

pub(crate) struct RunningWs {
    local_addr: SocketAddr,
    stop: CancellationToken,
    task: Option<JoinHandle<()>>,
    sessions: SessionSet,
    deadline: Duration,
}

impl RunningWs {
    pub(crate) fn start(
        local_addr: SocketAddr,
        stop: CancellationToken,
        task: JoinHandle<()>,
        sessions: SessionSet,
    ) -> Self {
        Self {
            local_addr,
            stop,
            task: Some(task),
            sessions,
            deadline: SHUTDOWN_DEADLINE,
        }
    }

    pub(crate) fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub(crate) fn set_shutdown_deadline(&mut self, deadline: Duration) {
        self.deadline = deadline;
    }

    pub(crate) async fn shutdown(mut self) {
        let deadline = self.deadline;
        let stop = self.stop.clone();
        let task = self.task.take();
        let sessions = self.sessions.clone();
        shutdown_listener(stop, task, &sessions, deadline).await;
    }
}

impl Drop for RunningWs {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
