//! Broker operations share one timeout. The response deadline stays in the session.

use std::{future::Future, time::Duration};

use json_rpc_transport::TransportError;

pub(crate) async fn bounded<T, F>(duration: Duration, future: F) -> Result<T, TransportError>
where
    F: Future<Output = Result<T, TransportError>>,
{
    match tokio::time::timeout(duration, future).await {
        Ok(result) => result,
        Err(_) => Err(TransportError::new("broker operation timed out")),
    }
}

pub(crate) fn nonzero(duration: Duration, message: &'static str) -> Result<(), TransportError> {
    if duration.is_zero() {
        Err(TransportError::new(message))
    } else {
        Ok(())
    }
}
