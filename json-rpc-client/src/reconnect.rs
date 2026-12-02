//! Connect attempts outside the client session.
//!
//! [`ReconnectSupervisor`] calls a closure and builds an [`RpcClient`] with
//! [`RpcClient::new_with_config`]. A call that already finished stays on that
//! client. This type does not send it again.

use std::time::Duration;

use crate::{RpcClient, RpcClientConfig, RpcClientError, RpcClientTransport, TransportError};

/// Pause between connect attempts.
///
/// After failed attempt `n` (counting from 1) the base pause is [`Self::initial`]
/// multiplied by [`Self::multiplier`] to the power `n - 1`. The slept pause adds
/// [`Self::jitter_permille`] thousandths of that base. Zero jitter leaves the
/// base unchanged. The sum of pauses that start stays within [`Self::budget`].
///
/// A pause of zero, a pause that does not fit in the remaining budget, and a
/// duration that overflows all end the cycle before `sleep`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReconnectPolicy {
    /// Pause after the first failed connect.
    pub initial: Duration,
    /// Growth of each later pause. Must be at least 1.
    pub multiplier: u32,
    /// Additive fraction of the current pause, in thousandths from 0 to 1000.
    pub jitter_permille: u32,
    /// Limit on the sum of pauses that start.
    pub budget: Duration,
}

/// Builds a client again after the connect closure fails.
///
/// `connect` is a closure, not a transport trait. [`Self::client`] returns the
/// client it already built and does not call the closure. [`Self::reconnect`]
/// drops that client and runs the same cycle.
pub struct ReconnectSupervisor<T, F> {
    config: RpcClientConfig,
    policy: ReconnectPolicy,
    connect: F,
    ready: Option<RpcClient<T>>,
}

impl<T, F> ReconnectSupervisor<T, F>
where
    T: RpcClientTransport,
    F: FnMut() -> Result<T, TransportError>,
{
    /// Supervisor for `config` and `policy`.
    pub fn new(config: RpcClientConfig, policy: ReconnectPolicy, connect: F) -> Self {
        Self {
            config,
            policy,
            connect,
            ready: None,
        }
    }

    /// The client from the last successful connect, or a new one.
    ///
    /// # Errors
    ///
    /// [`RpcClientError::InvalidConfiguration`] when [`ReconnectPolicy::multiplier`]
    /// is 0 or [`ReconnectPolicy::jitter_permille`] is above 1000. The closure
    /// is not called.
    /// [`RpcClientError::Transport`] when the closure keeps failing and the next
    /// pause does not start. The error is the last closure failure.
    /// [`RpcClientError::InvalidConfiguration`] from [`RpcClient::new_with_config`]
    /// when the client config is rejected.
    pub async fn client(&mut self) -> Result<RpcClient<T>, RpcClientError> {
        if let Some(client) = &self.ready {
            return Ok(client.clone());
        }
        self.assemble().await
    }

    /// Drops the built client and connects again.
    ///
    /// # Errors
    ///
    /// Same as [`Self::client`].
    pub async fn reconnect(&mut self) -> Result<RpcClient<T>, RpcClientError> {
        self.ready = None;
        self.client().await
    }

    async fn assemble(&mut self) -> Result<RpcClient<T>, RpcClientError> {
        validate_policy(self.policy)?;
        let mut spent = Duration::ZERO;
        let mut attempt = 1_u32;
        loop {
            match (self.connect)() {
                Ok(transport) => {
                    let client = RpcClient::new_with_config(transport, self.config.clone())?;
                    self.ready = Some(client.clone());
                    return Ok(client);
                }
                Err(error) => {
                    let Some(pause) = pause_after(self.policy, attempt) else {
                        return Err(RpcClientError::Transport(error));
                    };
                    // A zero pause would spin without leaving the budget.
                    if pause.is_zero() {
                        return Err(RpcClientError::Transport(error));
                    }
                    let Some(next) = spent.checked_add(pause) else {
                        return Err(RpcClientError::Transport(error));
                    };
                    if next > self.policy.budget {
                        return Err(RpcClientError::Transport(error));
                    }
                    // `sleep` adds the pause to `Instant`. An overflow there panics.
                    if tokio::time::Instant::now().checked_add(pause).is_none() {
                        return Err(RpcClientError::Transport(error));
                    }
                    tokio::time::sleep(pause).await;
                    spent = next;
                    attempt = match attempt.checked_add(1) {
                        Some(next_attempt) => next_attempt,
                        None => return Err(RpcClientError::Transport(error)),
                    };
                }
            }
        }
    }
}

fn validate_policy(policy: ReconnectPolicy) -> Result<(), RpcClientError> {
    if policy.multiplier == 0 {
        return Err(RpcClientError::InvalidConfiguration(
            "multiplier must be at least 1".to_owned(),
        ));
    }
    if policy.jitter_permille > 1000 {
        return Err(RpcClientError::InvalidConfiguration(
            "jitter_permille must be at most 1000".to_owned(),
        ));
    }
    Ok(())
}

/// Base pause after `attempt`, plus the configured fraction.
///
/// `None` means the duration overflowed. The caller does not sleep.
fn pause_after(policy: ReconnectPolicy, attempt: u32) -> Option<Duration> {
    let mut pause = policy.initial;
    let mut step = 1_u32;
    while step < attempt {
        pause = pause.checked_mul(policy.multiplier)?;
        step = step.checked_add(1)?;
    }
    let extra = scale_permille(pause, policy.jitter_permille)?;
    pause.checked_add(extra)
}

fn scale_permille(pause: Duration, permille: u32) -> Option<Duration> {
    if permille == 0 {
        return Some(Duration::ZERO);
    }
    let nanos = pause.as_nanos().checked_mul(u128::from(permille))?;
    duration_from_nanos(nanos / 1000)
}

fn duration_from_nanos(nanos: u128) -> Option<Duration> {
    let secs = u64::try_from(nanos / 1_000_000_000).ok()?;
    let sub = (nanos % 1_000_000_000) as u32;
    Some(Duration::new(secs, sub))
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use bytes::Bytes;
    use serde_json::{Value, json};

    use super::*;
    use crate::{CallEvent, ClientTransportFuture};

    struct Echo;

    impl RpcClientTransport for Echo {
        fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
            let request: Value = serde_json::from_slice(&message).unwrap_or(Value::Null);
            let id = request.get("id").cloned().unwrap_or(Value::Null);
            let body = json!({
                "jsonrpc": "2.0",
                "result": ["ok"],
                "id": id,
            });
            let bytes = Bytes::from(serde_json::to_vec(&body).unwrap_or_default());
            Box::pin(async move { Ok(Some(bytes)) })
        }
    }

    fn failure<T>(result: Result<T, RpcClientError>) -> RpcClientError {
        match result {
            Ok(_) => panic!("expected the connect cycle to fail"),
            Err(error) => error,
        }
    }

    fn policy(initial_ms: u64, multiplier: u32, jitter: u32, budget_ms: u64) -> ReconnectPolicy {
        ReconnectPolicy {
            initial: Duration::from_millis(initial_ms),
            multiplier,
            jitter_permille: jitter,
            budget: Duration::from_millis(budget_ms),
        }
    }

    fn supervisor(
        policy: ReconnectPolicy,
        calls: Arc<AtomicUsize>,
        succeed_at: Option<usize>,
    ) -> ReconnectSupervisor<Echo, impl FnMut() -> Result<Echo, TransportError>> {
        ReconnectSupervisor::new(RpcClientConfig::default(), policy, move || {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            if succeed_at.is_some_and(|first_success| n >= first_success) {
                Ok(Echo)
            } else {
                Err(TransportError::new(format!("down-{n}")))
            }
        })
    }

    #[tokio::test(start_paused = true)]
    async fn second_build_yields_success_and_the_next_client_reuses_it() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut supervisor = supervisor(policy(10, 2, 0, 25), Arc::clone(&calls), Some(1));
        let client = supervisor.client().await.unwrap();
        let mut events = client.request_observed("echo", None, None).await.unwrap();
        assert_eq!(events.recv().await, Some(CallEvent::Success(json!(["ok"]))));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let _again = supervisor.client().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn failed_closure_stops_when_the_next_pause_does_not_fit() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut supervisor = supervisor(policy(10, 2, 0, 25), Arc::clone(&calls), None);
        let error = failure(supervisor.client().await);
        match error {
            RpcClientError::Transport(inner) => {
                assert_eq!(inner, TransportError::new("down-1"));
            }
            other => panic!("expected the last transport error, got {other}"),
        }
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn invalid_policy_does_not_call_the_closure() {
        for policy in [policy(10, 0, 0, 25), policy(10, 2, 1001, 25)] {
            let calls = Arc::new(AtomicUsize::new(0));
            let mut supervisor = supervisor(policy, Arc::clone(&calls), Some(0));
            let error = failure(supervisor.client().await);
            assert!(matches!(error, RpcClientError::InvalidConfiguration(_)));
            assert_eq!(calls.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn reconnect_calls_the_closure_again() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut supervisor = supervisor(policy(10, 2, 0, 25), Arc::clone(&calls), Some(1));
        let _first = supervisor.client().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let client = supervisor.reconnect().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        let mut events = client.request_observed("echo", None, None).await.unwrap();
        assert_eq!(events.recv().await, Some(CallEvent::Success(json!(["ok"]))));
    }

    #[tokio::test(start_paused = true)]
    async fn zero_initial_and_budget_try_once() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut supervisor = supervisor(policy(0, 1, 0, 0), Arc::clone(&calls), None);
        let error = failure(supervisor.client().await);
        assert!(matches!(error, RpcClientError::Transport(_)));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn overflowing_pause_is_absent() {
        let initial = Duration::new(u64::MAX / 2 + 1, 0);
        let policy = ReconnectPolicy {
            initial,
            multiplier: 2,
            jitter_permille: 0,
            budget: Duration::MAX,
        };
        assert_eq!(pause_after(policy, 1), Some(initial));
        assert_eq!(pause_after(policy, 2), None);
    }

    #[tokio::test(start_paused = true)]
    async fn duration_overflow_stops_without_a_panic() {
        let calls = Arc::new(AtomicUsize::new(0));
        let policy = ReconnectPolicy {
            initial: Duration::MAX,
            multiplier: 2,
            jitter_permille: 1,
            budget: Duration::MAX,
        };
        let mut supervisor = supervisor(policy, Arc::clone(&calls), None);
        let error = failure(supervisor.client().await);
        assert!(matches!(error, RpcClientError::Transport(_)));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn jitter_grows_the_pause_before_the_budget_check() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut supervisor = supervisor(policy(10, 2, 1000, 15), Arc::clone(&calls), None);
        let error = failure(supervisor.client().await);
        assert!(matches!(error, RpcClientError::Transport(_)));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
