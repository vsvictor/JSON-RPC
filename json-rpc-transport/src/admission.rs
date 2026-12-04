//! One association slot and the listener deadline that releases it.
//!
//! A slot is one accepted connection or one new datagram peer. Drop releases
//! it. There is no second release call.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::task::{AbortHandle, JoinHandle};

use crate::server_transport::{JsonRpcProtocol, TransportContext};

/// Direct `serve` uses this when the caller does not pass a deadline.
pub const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(5);

/// Holds one association slot until drop. [`AssociationPermit::vacant`] holds none.
pub struct AssociationPermit {
    _release: Option<Box<dyn Send>>,
}

impl AssociationPermit {
    /// No slot. The trait default returns this so a test protocol does not
    /// count a limit that belongs to [`crate`] server code.
    pub fn vacant() -> Self {
        Self { _release: None }
    }

    /// `resource` drops with this permit. A semaphore permit is enough.
    pub fn hold(resource: impl Send + 'static) -> Self {
        Self {
            _release: Some(Box::new(resource)),
        }
    }
}

/// Resource from an SRT, SCTP, or DCCP accept hook. It drops with the session task.
pub struct AssociationLease {
    _resource: Option<Box<dyn Send>>,
}

impl AssociationLease {
    /// Hook that has nothing to keep.
    pub fn empty() -> Self {
        Self { _resource: None }
    }

    /// Keep `resource` until the session task drops this lease.
    pub fn hold(resource: impl Send + 'static) -> Self {
        Self {
            _resource: Some(Box::new(resource)),
        }
    }
}

/// The accept hook refused the socket. The listener closes it and takes no slot.
#[derive(Debug)]
pub struct AcceptHookError {
    message: String,
}

impl AcceptHookError {
    /// `message` is the refusal text. The hook does not see the server.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl std::fmt::Display for AcceptHookError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for AcceptHookError {}

/// Accept hook for SRT, SCTP, and DCCP. Empty is the default and calls nothing.
#[derive(Clone, Default)]
pub struct AcceptHook {
    call: Option<Arc<dyn Fn() -> Result<AssociationLease, AcceptHookError> + Send + Sync>>,
}

impl AcceptHook {
    /// No external resource. [`Self::lease`] returns an empty lease.
    pub fn empty() -> Self {
        Self { call: None }
    }

    /// `hook` returns a lease or an error. It does not receive the server.
    pub fn new<F>(hook: F) -> Self
    where
        F: Fn() -> Result<AssociationLease, AcceptHookError> + Send + Sync + 'static,
    {
        Self {
            call: Some(Arc::new(hook)),
        }
    }

    /// Empty hooks do not run a function. A user hook runs once per call.
    pub fn lease(&self) -> Result<AssociationLease, AcceptHookError> {
        match &self.call {
            None => Ok(AssociationLease::empty()),
            Some(hook) => hook(),
        }
    }
}

/// Abort handles of session tasks an accept loop spawned.
///
/// Dropping a [`JoinHandle`] detaches the task. Shutdown aborts through these
/// handles, including a task that never reads the stop token.
#[derive(Clone, Default)]
pub struct SessionSet {
    aborts: Arc<Mutex<Vec<AbortHandle>>>,
}

impl SessionSet {
    /// Empty set.
    pub fn new() -> Self {
        Self {
            aborts: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Remember `handle` so shutdown can abort it after the accept task is gone.
    ///
    /// Finished handles are dropped first. Dropping the [`AbortHandle`] releases
    /// the task cell. A task that is still running stays, including one whose
    /// abort has not reached `is_finished` yet.
    pub fn track(&self, handle: &JoinHandle<()>) {
        let mut guard = self
            .aborts
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        guard.retain(|abort| !abort.is_finished());
        guard.push(handle.abort_handle());
    }

    /// How many handles `track` still holds. Test-only: there is no public counter.
    #[cfg(test)]
    fn tracked(&self) -> usize {
        self.aborts
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .len()
    }

    /// Abort every tracked task. A finished task is unchanged.
    pub fn abort_all(&self) {
        let mut guard = self.aborts.lock().unwrap_or_else(|poison| poison.into_inner());
        for abort in guard.drain(..) {
            abort.abort();
        }
    }
}

/// Spawn `future` and track it on `sessions`.
pub fn spawn_session<F>(sessions: &SessionSet, future: F) -> JoinHandle<()>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let handle = tokio::spawn(future);
    sessions.track(&handle);
    handle
}

/// Cancel `stop`, wait up to `deadline`, then abort the accept task and every
/// session task it spawned.
pub async fn shutdown_listener(
    stop: crate::CancellationToken,
    accept: Option<JoinHandle<()>>,
    sessions: &SessionSet,
    deadline: Duration,
) {
    stop.cancel();
    if let Some(mut accept) = accept {
        tokio::select! {
            biased;
            _ = &mut accept => {}
            _ = tokio::time::sleep(deadline) => {
                sessions.abort_all();
                accept.abort();
            }
        }
    }
    sessions.abort_all();
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
}

/// Opens one session and closes it exactly once, on drop. The permit drops with it.
pub struct AdmittedSession<P: JsonRpcProtocol> {
    protocol: Arc<P>,
    context: TransportContext,
    _permit: AssociationPermit,
}

impl<P: JsonRpcProtocol> AdmittedSession<P> {
    /// `None` means there is no slot. `session_opened` was not called.
    pub fn open(protocol: Arc<P>, context: TransportContext) -> Option<Self> {
        let permit = protocol.try_admit()?;
        protocol.session_opened(&context);
        Some(Self {
            protocol,
            context,
            _permit: permit,
        })
    }
}

impl<P: JsonRpcProtocol> Drop for AdmittedSession<P> {
    fn drop(&mut self) {
        self.protocol.session_closed(&self.context);
    }
}

#[cfg(test)]
mod tests {
    use super::{SessionSet, spawn_session};

    #[tokio::test]
    async fn track_prunes_a_finished_handle_and_keeps_a_running_one() {
        let sessions = SessionSet::new();
        let finished = spawn_session(&sessions, async {});
        finished.await.unwrap();

        let running = spawn_session(&sessions, std::future::pending::<()>());
        assert_eq!(sessions.tracked(), 1);

        let still_running = spawn_session(&sessions, std::future::pending::<()>());
        assert_eq!(sessions.tracked(), 2);

        running.abort();
        still_running.abort();
    }
}
