//! Per-session terminal-response cache.
//!
//! The key is `(TransportContext.connection_id, IdempotencyKey)`. The map lives
//! on the session, so `session_closed` drops it. A call that does not name a
//! live session does not read or write this map.

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use crate::IdempotencyKey;

/// Entries kept for one session. Twice the 30 s typical request timeout.
const TTL: Duration = Duration::from_secs(60);
const CAPACITY: usize = 1024;

pub(crate) struct Cache {
    map: HashMap<IdempotencyKey, Entry>,
}

struct Entry {
    method: String,
    params: Option<String>,
    stored: Instant,
    bytes: Vec<u8>,
}

pub(crate) enum Decision {
    Miss,
    Replay(Vec<u8>),
    Conflict,
}

impl Cache {
    pub(crate) fn new() -> Self {
        Self {
            map: HashMap::new(),
        }
    }

    pub(crate) fn decide(
        &mut self,
        key: &IdempotencyKey,
        method: &str,
        params: Option<&str>,
    ) -> Decision {
        self.purge(Instant::now());
        match self.map.get(key) {
            None => Decision::Miss,
            Some(entry) if entry.method == method && entry.params.as_deref() == params => {
                Decision::Replay(entry.bytes.clone())
            }
            Some(_) => Decision::Conflict,
        }
    }

    pub(crate) fn remember(
        &mut self,
        key: IdempotencyKey,
        method: String,
        params: Option<String>,
        bytes: Vec<u8>,
    ) {
        let now = Instant::now();
        self.purge(now);
        if !self.map.contains_key(&key) && self.map.len() >= CAPACITY {
            self.evict_oldest();
        }
        self.map.insert(
            key,
            Entry {
                method,
                params,
                stored: now,
                bytes,
            },
        );
    }

    fn purge(&mut self, now: Instant) {
        self.map
            .retain(|_, entry| now.saturating_duration_since(entry.stored) < TTL);
    }

    fn evict_oldest(&mut self) {
        let oldest = self
            .map
            .iter()
            .min_by_key(|(_, entry)| entry.stored)
            .map(|(key, _)| key.clone());
        if let Some(oldest) = oldest {
            self.map.remove(&oldest);
        }
    }
}
