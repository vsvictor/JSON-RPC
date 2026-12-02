//! Ping loop for one client session.
//!
//! The task stays alive while the frequency is `None` and does not call
//! `transport_ping`. A frequency starts the first ping after one period.
//! Missed ticks are skipped. The session task is not aborted when this loop
//! stops.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use json_rpc_transport::{RpcClientTransport, TransportError};
use tokio::{sync::watch, time::MissedTickBehavior};

pub(crate) async fn run<T>(
    transport: Arc<T>,
    mut frequency: watch::Receiver<Option<Duration>>,
    max_missed_pongs: Arc<AtomicU32>,
    stopped: Arc<Mutex<Option<TransportError>>>,
) where
    T: RpcClientTransport,
{
    let mut missed = 0_u32;
    loop {
        let current = *frequency.borrow_and_update();
        let period = match current {
            Some(period) => period,
            None => {
                if frequency.changed().await.is_err() {
                    return;
                }
                continue;
            }
        };
        let mut ticker = tokio::time::interval(period);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        ticker.tick().await;
        loop {
            tokio::select! {
                biased;
                changed = frequency.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    break;
                }
                _ = ticker.tick() => {
                    if !pulse(
                        transport.as_ref(),
                        period,
                        &mut missed,
                        &max_missed_pongs,
                        &stopped,
                    )
                    .await
                    {
                        return;
                    }
                }
            }
        }
    }
}

async fn pulse<T>(
    transport: &T,
    period: Duration,
    missed: &mut u32,
    max_missed_pongs: &AtomicU32,
    stopped: &Mutex<Option<TransportError>>,
) -> bool
where
    T: RpcClientTransport + ?Sized,
{
    let failure = match tokio::time::timeout(period, transport.transport_ping()).await {
        Ok(Ok(())) => {
            *missed = 0;
            return true;
        }
        Ok(Err(error)) => error,
        Err(_elapsed) => TransportError::new("pong deadline exceeded"),
    };
    *missed = missed.saturating_add(1);
    if *missed < max_missed_pongs.load(Ordering::Relaxed) {
        return true;
    }
    let mut last = failure;
    for _ in 0..3 {
        match tokio::time::timeout(period, transport.restore()).await {
            Ok(Ok(())) => {
                *missed = 0;
                return true;
            }
            Ok(Err(error)) => last = error,
            Err(_elapsed) => last = TransportError::new("restore deadline exceeded"),
        }
    }
    if transport.supports_reconnect() {
        tokio::time::sleep(period).await;
        match tokio::time::timeout(period, transport.reconnect()).await {
            Ok(Ok(())) => {
                *missed = 0;
                return true;
            }
            Ok(Err(error)) => last = error,
            Err(_elapsed) => last = TransportError::new("reconnect deadline exceeded"),
        }
    }
    remember(stopped, last);
    false
}

fn remember(stopped: &Mutex<Option<TransportError>>, error: TransportError) {
    let mut guard = match stopped.lock() {
        Ok(guard) => guard,
        Err(poison) => poison.into_inner(),
    };
    *guard = Some(error);
}
