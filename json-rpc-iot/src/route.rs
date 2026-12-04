//! One correlation owns every frame of one call. A retired id matches nothing.

use std::sync::{
    Arc, Mutex as StdMutex,
    atomic::{AtomicBool, Ordering},
};

use bytes::Bytes;
use json_rpc_transport::{CancellationToken, SessionObserver, TransportError};
use tokio::sync::{Mutex, mpsc};

use crate::id::new_id;

/// Push is a bounded queue, not a mailbox.
pub(crate) const PUSH_CAPACITY: usize = 256;

struct Slot {
    tx: mpsc::Sender<Result<Bytes, TransportError>>,
    cancel: CancellationToken,
    _watch: Watch,
}

struct Watch {
    stop: CancellationToken,
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// Pending calls and the push queue.
pub(crate) struct Router {
    pending: Mutex<std::collections::HashMap<String, Slot>>,
    push_tx: Mutex<Option<mpsc::Sender<Bytes>>>,
    push_rx: Mutex<mpsc::Receiver<Bytes>>,
    ingress: AtomicBool,
    observer: StdMutex<Option<SessionObserver>>,
}

/// Result of offering one push.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PushOffer {
    Queued,
    Closed,
}

impl Router {
    pub(crate) fn new() -> Arc<Self> {
        let (tx, rx) = mpsc::channel(PUSH_CAPACITY);
        Arc::new(Self {
            pending: Mutex::new(std::collections::HashMap::new()),
            push_tx: Mutex::new(Some(tx)),
            push_rx: Mutex::new(rx),
            ingress: AtomicBool::new(true),
            observer: StdMutex::new(None),
        })
    }

    pub(crate) fn set_observer(&self, observer: SessionObserver) {
        let mut slot = self
            .observer
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        *slot = Some(observer);
    }

    /// A document without `id` reaches the session observer before [`Self::push`].
    pub(crate) async fn observe_notification(&self, body: &Bytes) {
        if !lacks_id(body) {
            return;
        }
        let call = {
            let slot = self
                .observer
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            slot.clone()
        };
        if let Some(call) = call {
            call.observe(body.clone()).await;
        }
    }

    pub(crate) fn ingress_open(&self) -> bool {
        self.ingress.load(Ordering::SeqCst)
    }

    pub(crate) async fn open_slot(
        self: &Arc<Self>,
        cancel: CancellationToken,
        buffer: usize,
    ) -> Result<(String, mpsc::Receiver<Result<Bytes, TransportError>>), TransportError> {
        let id = new_id()?;
        let (tx, rx) = mpsc::channel(buffer.max(1));
        let stop = CancellationToken::new();
        let watch = Watch { stop: stop.clone() };
        {
            let mut pending = self.pending.lock().await;
            if pending.contains_key(&id) {
                return Err(TransportError::new("duplicate correlation"));
            }
            pending.insert(
                id.clone(),
                Slot {
                    tx,
                    cancel: cancel.clone(),
                    _watch: watch,
                },
            );
        }
        let router = Arc::clone(self);
        let watch_id = id.clone();
        let watch_cancel = cancel.clone();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = stop.cancelled() => {}
                _ = watch_cancel.cancelled() => {
                    router.retire(&watch_id).await;
                }
            }
        });
        if cancel.is_cancelled() {
            self.retire(&id).await;
        }
        Ok((id, rx))
    }

    pub(crate) async fn retire(&self, id: &str) {
        self.pending.lock().await.remove(id);
    }

    /// Drop every call whose token has already fired.
    pub(crate) async fn retire_cancelled(&self) {
        self.pending
            .lock()
            .await
            .retain(|_, slot| !slot.cancel.is_cancelled());
    }

    pub(crate) async fn fail_all(&self) {
        self.pending.lock().await.clear();
    }

    /// Deliver one frame. An unknown or retired correlation is ignored.
    pub(crate) async fn deliver(&self, id: &str, bytes: Bytes, terminal: bool) {
        let tx = {
            let mut pending = self.pending.lock().await;
            let Some(slot) = pending.get(id) else {
                return;
            };
            if slot.cancel.is_cancelled() {
                pending.remove(id);
                return;
            }
            let tx = slot.tx.clone();
            if terminal {
                pending.remove(id);
            }
            tx
        };
        let _ = tx.send(Ok(bytes)).await;
    }

    pub(crate) async fn push(&self, bytes: Bytes) -> PushOffer {
        let mut slot = self.push_tx.lock().await;
        let Some(tx) = slot.as_ref() else {
            return PushOffer::Closed;
        };
        match tx.try_send(bytes) {
            Ok(()) => PushOffer::Queued,
            Err(mpsc::error::TrySendError::Full(_)) | Err(mpsc::error::TrySendError::Closed(_)) => {
                *slot = None;
                self.ingress.store(false, Ordering::SeqCst);
                PushOffer::Closed
            }
        }
    }

    pub(crate) async fn close_push(&self) {
        *self.push_tx.lock().await = None;
        self.ingress.store(false, Ordering::SeqCst);
    }

    pub(crate) async fn reopen_push(&self) {
        let (tx, rx) = mpsc::channel(PUSH_CAPACITY);
        *self.push_tx.lock().await = Some(tx);
        *self.push_rx.lock().await = rx;
        self.ingress.store(true, Ordering::SeqCst);
    }

    pub(crate) async fn receive_push(&self) -> Result<Bytes, TransportError> {
        self.push_rx
            .lock()
            .await
            .recv()
            .await
            .ok_or_else(|| TransportError::new("push closed"))
    }
}

fn lacks_id(document: &[u8]) -> bool {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(document) else {
        return false;
    };
    value
        .as_object()
        .is_some_and(|object| !object.contains_key("id"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn one_correlation_yields_seq_frames_in_arrival_order() {
        let router = Router::new();
        let (id, mut rx) = router.open_slot(CancellationToken::new(), 8).await.unwrap();
        let (other, mut other_rx) = router.open_slot(CancellationToken::new(), 8).await.unwrap();
        let frames = [b"seq-0".as_slice(), b"seq-1".as_slice(), b"terminal"];
        for (index, frame) in frames.iter().enumerate() {
            router
                .deliver(&id, Bytes::copy_from_slice(frame), index == 2)
                .await;
        }
        router
            .deliver(&id, Bytes::from_static(b"late"), false)
            .await;
        router
            .deliver("foreign", Bytes::from_static(b"nope"), true)
            .await;
        assert_eq!(rx.recv().await.unwrap().unwrap().as_ref(), b"seq-0");
        assert_eq!(rx.recv().await.unwrap().unwrap().as_ref(), b"seq-1");
        assert_eq!(rx.recv().await.unwrap().unwrap().as_ref(), b"terminal");
        assert!(rx.recv().await.is_none());
        assert!(other_rx.try_recv().is_err());
        assert_ne!(id, other);
    }

    #[tokio::test]
    async fn cancelling_retires_the_correlation_before_a_later_publish() {
        let router = Router::new();
        let cancel = CancellationToken::new();
        let (id, mut rx) = router.open_slot(cancel.clone(), 4).await.unwrap();
        let (other, mut other_rx) = router.open_slot(CancellationToken::new(), 4).await.unwrap();
        cancel.cancel();
        router.retire_cancelled().await;
        router.deliver(&id, Bytes::from_static(b"late"), true).await;
        assert!(rx.recv().await.is_none());
        assert!(other_rx.try_recv().is_err());
        let _ = other;
    }

    #[tokio::test]
    async fn a_full_push_queue_closes_and_leaves_an_already_queued_rpc() {
        let router = Router::new();
        let (id, mut rx) = router.open_slot(CancellationToken::new(), 4).await.unwrap();
        router.deliver(&id, Bytes::from_static(b"rpc"), false).await;
        for index in 0..PUSH_CAPACITY {
            assert_eq!(
                router
                    .push(Bytes::from(vec![u8::try_from(index).unwrap_or(0)]))
                    .await,
                PushOffer::Queued
            );
        }
        assert_eq!(
            router.push(Bytes::from_static(b"overflow")).await,
            PushOffer::Closed
        );
        assert!(!router.ingress_open());
        assert_eq!(rx.recv().await.unwrap().unwrap().as_ref(), b"rpc");
        for _ in 0..PUSH_CAPACITY {
            assert!(router.receive_push().await.is_ok());
        }
        assert_eq!(
            router.receive_push().await.unwrap_err().to_string(),
            "push closed"
        );
    }
}
