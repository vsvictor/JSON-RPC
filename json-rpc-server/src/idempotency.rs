//! One attempt per idempotency key on the server.
//!
//! The map key is [`IdempotencyKey`]. `connection_id` is not part of the key.
//! The cache lives for the process, so `session_closed` does not drop it and
//! does not close waiters. A call that does not name a live session does not
//! read or write this map.
//!
//! `InFlight` is the single attempt. Waiters block on a oneshot outside the
//! cache lock. Only that attempt number may become `Stored`. `finish` and
//! `abandon` still run when the leader session is already gone.
//!
//! [`RpcServer::new`](crate::RpcServer::new) keeps the map in memory. A file
//! is opened only by [`RpcServer::with_idempotency_file`](crate::RpcServer::with_idempotency_file).
//! The file stores `Stored` entries as Unix milliseconds. `InFlight` and
//! `connection_id` are not written.
//!
//! The sidecar lock is taken when `begin` makes this process the leader and
//! held until that `Stored` entry is written and `rename` has finished. A
//! second key led by this process keeps the same lock until it is stored or
//! abandoned. The handler of this process runs while the lock is held. The
//! cache mutex is not held across the handler. Another process waits on the
//! sidecar and does not read `InFlight` from the file. `load` drops its lock
//! before it returns. `rename` does not replace the sidecar, so the lock
//! outlives the target inode.

use std::{
    collections::HashMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use tokio::sync::oneshot;

use serde::{Deserialize, Serialize};

use crate::IdempotencyKey;

/// Twice the 30 s typical request timeout.
const TTL: Duration = Duration::from_secs(60);
const CAPACITY: usize = 1024;

/// Why [`crate::RpcServer::with_idempotency_file`] did not return a server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdempotencyFileError {
    /// The document is not version 1, or an entry cannot be decoded.
    Corrupt,
    /// The path cannot be read, or the sidecar lock was refused.
    /// The target is left unchanged.
    Unavailable,
}

impl std::fmt::Display for IdempotencyFileError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Corrupt => formatter.write_str("idempotency file is corrupt"),
            Self::Unavailable => formatter.write_str("idempotency file is not available"),
        }
    }
}

impl std::error::Error for IdempotencyFileError {}

pub(crate) struct Cache {
    map: HashMap<IdempotencyKey, Slot>,
    next_attempt: u64,
    file: Option<PathBuf>,
    /// Sidecar held from leadership until no `InFlight` remains.
    /// A second descriptor in this process would block on Darwin.
    held: Option<FileLock>,
}

enum Slot {
    InFlight {
        attempt: u64,
        method: String,
        params: Option<String>,
        waiters: Vec<oneshot::Sender<Outcome>>,
    },
    Stored {
        method: String,
        params: Option<String>,
        stored: Instant,
        /// Wall age was already at least 60 s when this entry was read.
        /// `stored` may be `now` when the monotonic clock cannot hold that age.
        wall_expired: bool,
        bytes: Vec<u8>,
    },
}

/// What `begin` decided while the cache lock was held.
pub(crate) enum Begin {
    /// This call owns the attempt. Dropping it without [`Cache::finish`] cancels it.
    Lead(u64),
    /// Same body is already running. The handler must not run.
    Wait(oneshot::Receiver<Outcome>),
    /// Same body is already stored and younger than 60 s. TTL is left unchanged.
    Replay(Vec<u8>),
    /// The key is taken by a different body that is still inside 60 s.
    Conflict,
    /// Every slot is `InFlight`. The handler must not run.
    Full,
    /// The key is 60 s old, or the map is full and holds a `Stored` entry.
    /// Stored bytes are not returned. The handler must not run.
    Storage,
}

/// Terminal bytes of the leader, or a lost attempt.
#[derive(Clone)]
pub(crate) enum Outcome {
    Terminal(Vec<u8>),
    Lost,
}

impl Cache {
    pub(crate) fn new() -> Self {
        Self {
            map: HashMap::new(),
            next_attempt: 1,
            file: None,
            held: None,
        }
    }

    /// Loads `path` before any call. A missing or empty file stays uncreated.
    ///
    /// The sidecar lock is held only while the target is read, and it is
    /// released before this returns. A lock refusal leaves the target untouched.
    pub(crate) fn load(path: &Path) -> Result<Self, IdempotencyFileError> {
        let _lock = FileLock::acquire(path)?;
        let entries = read_entries(path)?;
        let mut cache = Self::new();
        cache.file = Some(path.to_path_buf());
        let now_instant = Instant::now();
        let now_wall = SystemTime::now();
        for entry in entries {
            if let Some((key, slot)) = accept_entry(entry, now_instant, now_wall)? {
                cache.map.insert(key, slot);
            }
        }
        Ok(cache)
    }

    pub(crate) fn begin(
        &mut self,
        key: IdempotencyKey,
        method: String,
        params: Option<String>,
    ) -> Begin {
        self.decide(key, method, params, Instant::now())
    }

    /// Same decision as [`Self::begin`] at `now`. Test builds only.
    #[cfg(test)]
    pub(crate) fn begin_at(
        &mut self,
        key: IdempotencyKey,
        method: String,
        params: Option<String>,
        now: Instant,
    ) -> Begin {
        self.decide(key, method, params, now)
    }

    fn decide(
        &mut self,
        key: IdempotencyKey,
        method: String,
        params: Option<String>,
        now: Instant,
    ) -> Begin {
        let purged = self.purge(now);
        let begun = match self.lookup(&key, &method, &params, now) {
            Some(Found::SameStored(bytes)) => {
                self.store_changed(purged);
                Begin::Replay(bytes)
            }
            Some(Found::Other) => {
                self.store_changed(purged);
                Begin::Conflict
            }
            Some(Found::Expired) => {
                self.store_changed(purged);
                Begin::Storage
            }
            Some(Found::SameFlight) => self.park(key, method, params, purged, now),
            None => self.lead(key, method, params, purged, now),
        };
        // `Lead` keeps the sidecar. Every other decision drops it when this
        // process has no attempt left.
        if !matches!(begun, Begin::Lead(_)) {
            self.release_if_idle();
        }
        begun
    }

    fn park(
        &mut self,
        key: IdempotencyKey,
        method: String,
        params: Option<String>,
        purged: bool,
        now: Instant,
    ) -> Begin {
        let parked = if let Some(Slot::InFlight { waiters, .. }) = self.map.get_mut(&key) {
            let (tx, rx) = oneshot::channel();
            waiters.push(tx);
            Some(rx)
        } else {
            None
        };
        if let Some(rx) = parked {
            self.store_changed(purged);
            Begin::Wait(rx)
        } else {
            // The InFlight entry is gone. The key is free: `Lead`, `Full`, or `Storage`.
            self.lead(key, method, params, purged, now)
        }
    }

    fn lead(
        &mut self,
        key: IdempotencyKey,
        method: String,
        params: Option<String>,
        purged: bool,
        now: Instant,
    ) -> Begin {
        // Take the sidecar only when this call is about to lead. Reloading
        // under that lock is what makes the previous process's `Stored` visible.
        // A cache that already holds the sidecar must not open a second descriptor.
        // A refused lock does not insert `InFlight` and does not return `Lead`.
        match self.claim_for_lead() {
            Claim::Refused => return closed_wait(),
            Claim::Acquired => {
                self.reload_stored();
                // The clock from before `acquire` is short by the sidecar wait.
                // An entry whose wall age already reached 60 s would still replay.
                let reloaded_at = Instant::now();
                match self.lookup(&key, &method, &params, reloaded_at) {
                    Some(Found::SameStored(bytes)) => {
                        self.store_changed(purged);
                        return Begin::Replay(bytes);
                    }
                    Some(Found::Other) => {
                        self.store_changed(purged);
                        return Begin::Conflict;
                    }
                    Some(Found::Expired) => {
                        self.store_changed(purged);
                        return Begin::Storage;
                    }
                    Some(Found::SameFlight) => {
                        return self.park(key, method, params, purged, now);
                    }
                    None => {}
                }
            }
            Claim::Proceed => {}
        }
        match self.make_room() {
            Room::Full => {
                self.store_changed(purged);
                return Begin::Full;
            }
            Room::Storage => {
                self.store_changed(purged);
                return Begin::Storage;
            }
            Room::Open => {}
        }
        let attempt = self.next_attempt;
        self.next_attempt = self.next_attempt.wrapping_add(1);
        self.map.insert(
            key,
            Slot::InFlight {
                attempt,
                method,
                params,
                waiters: Vec::new(),
            },
        );
        // A new `InFlight` is not stored. Aged `Stored` stays in the map.
        self.store_changed(purged);
        Begin::Lead(attempt)
    }

    /// Memory cache and an already-held sidecar proceed without a new descriptor.
    /// `Acquired` must reload. `Refused` must not lead.
    fn claim_for_lead(&mut self) -> Claim {
        if self.file.is_none() || self.held.is_some() {
            return Claim::Proceed;
        }
        let Some(path) = self.file.clone() else {
            return Claim::Proceed;
        };
        match FileLock::acquire(&path) {
            Ok(lock) => {
                self.held = Some(lock);
                Claim::Acquired
            }
            Err(_) => Claim::Refused,
        }
    }

    /// The file is the source of truth for `Stored` after a wait. `InFlight` stays.
    ///
    /// The monotonic clock and the wall clock are sampled together here, after
    /// the sidecar wait. The `Instant` from before `FileLock::acquire` is not
    /// used: pairing it with the later wall clock shifts `Stored` by the time
    /// spent blocked, and the next rewrite drops an entry that is still inside
    /// 60 s on the wall.
    fn reload_stored(&mut self) {
        let now = Instant::now();
        let now_wall = SystemTime::now();
        let Some(path) = self.file.clone() else {
            return;
        };
        let Ok(entries) = read_entries(&path) else {
            return;
        };
        self.map
            .retain(|_, slot| matches!(slot, Slot::InFlight { .. }));
        for entry in entries {
            let Ok(accepted) = accept_entry(entry, now, now_wall) else {
                continue;
            };
            let Some((key, slot)) = accepted else {
                continue;
            };
            if matches!(self.map.get(&key), Some(Slot::InFlight { .. })) {
                continue;
            }
            self.map.insert(key, slot);
        }
    }

    fn lookup(
        &self,
        key: &IdempotencyKey,
        method: &str,
        params: &Option<String>,
        now: Instant,
    ) -> Option<Found> {
        self.map.get(key).map(|slot| match slot {
            Slot::InFlight {
                method: stored_method,
                params: stored_params,
                ..
            } => {
                if stored_method == method && stored_params == params {
                    Found::SameFlight
                } else {
                    Found::Other
                }
            }
            Slot::Stored {
                method: stored_method,
                params: stored_params,
                stored,
                wall_expired,
                bytes,
            } => {
                if *wall_expired || now.saturating_duration_since(*stored) >= TTL {
                    Found::Expired
                } else if stored_method == method && stored_params == params {
                    Found::SameStored(bytes.clone())
                } else {
                    Found::Other
                }
            }
        })
    }

    fn release_if_idle(&mut self) {
        let busy = self
            .map
            .values()
            .any(|slot| matches!(slot, Slot::InFlight { .. }));
        if !busy {
            self.held = None;
        }
    }

    /// Stores `bytes` only when `attempt` still owns the slot.
    pub(crate) fn finish(
        &mut self,
        key: &IdempotencyKey,
        attempt: u64,
        bytes: Vec<u8>,
    ) -> Vec<oneshot::Sender<Outcome>> {
        self.complete(key, attempt, bytes, Instant::now())
    }

    /// Same store as [`Self::finish`] with `stored` as the entry's age. Test builds only.
    #[cfg(test)]
    pub(crate) fn finish_at(
        &mut self,
        key: &IdempotencyKey,
        attempt: u64,
        bytes: Vec<u8>,
        stored: Instant,
    ) -> Vec<oneshot::Sender<Outcome>> {
        self.complete(key, attempt, bytes, stored)
    }

    fn complete(
        &mut self,
        key: &IdempotencyKey,
        attempt: u64,
        bytes: Vec<u8>,
        stored: Instant,
    ) -> Vec<oneshot::Sender<Outcome>> {
        if !self.owns(key, attempt) {
            return Vec::new();
        }
        let Some(Slot::InFlight {
            method,
            params,
            waiters,
            ..
        }) = self.map.remove(key)
        else {
            return Vec::new();
        };
        self.map.insert(
            key.clone(),
            Slot::Stored {
                method,
                params,
                stored,
                wall_expired: false,
                bytes,
            },
        );
        self.persist();
        self.release_if_idle();
        waiters
    }

    /// Removes the attempt and returns the waiters. A newer attempt stays.
    pub(crate) fn abandon(
        &mut self,
        key: &IdempotencyKey,
        attempt: u64,
    ) -> Vec<oneshot::Sender<Outcome>> {
        if !self.owns(key, attempt) {
            return Vec::new();
        }
        let waiters = match self.map.remove(key) {
            Some(Slot::InFlight { waiters, .. }) => waiters,
            slot => {
                if let Some(slot) = slot {
                    self.map.insert(key.clone(), slot);
                }
                Vec::new()
            }
        };
        // A cancelled attempt does not write the target. The sidecar drops
        // once this process has no attempt left.
        self.release_if_idle();
        waiters
    }

    fn owns(&self, key: &IdempotencyKey, attempt: u64) -> bool {
        matches!(
            self.map.get(key),
            Some(Slot::InFlight {
                attempt: slot,
                ..
            }) if *slot == attempt
        )
    }

    /// Aged `Stored` stays in the map. `InFlight` stays. Nothing is removed.
    fn purge(&mut self, _now: Instant) -> bool {
        false
    }

    /// `Open` when a slot is free. `Full` when every slot is `InFlight`.
    /// `Storage` when the map is full and holds a `Stored` entry.
    /// Nothing is removed.
    fn make_room(&self) -> Room {
        if self.map.len() < CAPACITY {
            return Room::Open;
        }
        if self
            .map
            .values()
            .any(|slot| matches!(slot, Slot::Stored { .. }))
        {
            Room::Storage
        } else {
            Room::Full
        }
    }

    fn store_changed(&mut self, changed: bool) {
        if changed {
            self.persist();
        }
    }

    /// Writes every `Stored` entry, including one whose age reached 60 s.
    /// Disk errors stay here.
    ///
    /// The caller already holds the cache mutex. The bytes go out through the
    /// sidecar this cache already holds. A second [`FileLock::acquire`] in this
    /// process blocks on Darwin, so a cache that does not hold the sidecar
    /// leaves the target unchanged.
    fn persist(&mut self) {
        let Some(path) = self.file.clone() else {
            return;
        };
        if self.held.is_none() {
            return;
        }
        let document = FileDocument {
            version: 1,
            entries: self.stored_entries(),
        };
        let Ok(bytes) = serde_json::to_vec(&document) else {
            return;
        };
        write_replaced(&path, &bytes);
    }

    fn stored_entries(&self) -> Vec<FileEntry> {
        let now = Instant::now();
        let wall = SystemTime::now();
        let mut entries = Vec::new();
        for (key, slot) in &self.map {
            let Slot::Stored {
                method,
                params,
                stored,
                wall_expired,
                bytes,
            } = slot
            else {
                continue;
            };
            let mut age = now.saturating_duration_since(*stored);
            // The instant collapsed to `now`. Keep the file row at least 60 s old.
            if *wall_expired && age < TTL {
                age = TTL;
            }
            let Ok(body) = std::str::from_utf8(bytes) else {
                continue;
            };
            // An age the wall clock cannot express must not drop the row.
            // Epoch milliseconds stay expired for the next reader.
            let stored_ms = match wall_millis(wall, age) {
                Some(stored_ms) => stored_ms,
                None if *wall_expired => 0,
                None => continue,
            };
            entries.push(FileEntry {
                key: key.as_str().to_owned(),
                method: method.clone(),
                params: params.clone(),
                stored_ms,
                body: body.to_owned(),
            });
        }
        entries
    }
}

pub(crate) fn deliver(waiters: Vec<oneshot::Sender<Outcome>>, outcome: Outcome) {
    for waiter in waiters {
        let _ = waiter.send(outcome.clone());
    }
}

enum Claim {
    /// No file, or this process already holds the sidecar.
    Proceed,
    /// This call took the sidecar and must reload before it leads.
    Acquired,
    /// `FileLock::acquire` returned [`IdempotencyFileError::Unavailable`].
    Refused,
}

/// A receiver whose sender is already dropped.
///
/// [`crate::RpcServer`] maps that closed `Wait` to the existing
/// `WireKind::ConnectionFailure`. The handler does not run.
fn closed_wait() -> Begin {
    let (sender, receiver) = oneshot::channel();
    drop(sender);
    Begin::Wait(receiver)
}

enum Found {
    SameFlight,
    SameStored(Vec<u8>),
    Other,
    /// Wall age reached 60 s. The body is not a returnable reply.
    Expired,
}

enum Room {
    Open,
    Storage,
    Full,
}

#[derive(Serialize, Deserialize)]
struct FileDocument {
    version: u64,
    entries: Vec<FileEntry>,
}

#[derive(Serialize, Deserialize)]
struct FileEntry {
    key: String,
    method: String,
    params: Option<String>,
    stored_ms: u64,
    body: String,
}

static TEMP_TOKEN: AtomicU64 = AtomicU64::new(0);

fn accept_entry(
    entry: FileEntry,
    now_instant: Instant,
    now_wall: SystemTime,
) -> Result<Option<(IdempotencyKey, Slot)>, IdempotencyFileError> {
    let key = IdempotencyKey::try_from(entry.key.as_str())
        .map_err(|_| IdempotencyFileError::Corrupt)?;
    let stored_at = UNIX_EPOCH
        .checked_add(Duration::from_millis(entry.stored_ms))
        .ok_or(IdempotencyFileError::Corrupt)?;
    let age = now_wall
        .duration_since(stored_at)
        .map_err(|_| IdempotencyFileError::Corrupt)?;
    let (stored, wall_expired) = place_wall_age(now_instant, age);
    Ok(Some((
        key,
        Slot::Stored {
            method: entry.method,
            params: entry.params,
            stored,
            wall_expired,
            bytes: entry.body.into_bytes(),
        },
    )))
}

/// A wall age of at least 60 s stays expired. A failed `checked_sub` leaves
/// `stored` at `now` and sets the flag, so `lookup` does not see age 0.
fn place_wall_age(now: Instant, age: Duration) -> (Instant, bool) {
    place_wall_age_with(now, age, now.checked_sub(age), now.checked_sub(TTL))
}

fn place_wall_age_with(
    now: Instant,
    age: Duration,
    age_instant: Option<Instant>,
    ttl_instant: Option<Instant>,
) -> (Instant, bool) {
    let wall_expired = age >= TTL;
    let stored = if wall_expired {
        age_instant.or(ttl_instant).unwrap_or(now)
    } else {
        age_instant.unwrap_or(now)
    };
    (stored, wall_expired)
}

fn read_entries(path: &Path) -> Result<Vec<FileEntry>, IdempotencyFileError> {
    if !parent_dir(path).is_dir() {
        return Err(IdempotencyFileError::Unavailable);
    }
    match fs::read(path) {
        Ok(bytes) if bytes.is_empty() => Ok(Vec::new()),
        Ok(bytes) => decode_document(&bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(_) => Err(IdempotencyFileError::Unavailable),
    }
}

fn decode_document(bytes: &[u8]) -> Result<Vec<FileEntry>, IdempotencyFileError> {
    let document: FileDocument =
        serde_json::from_slice(bytes).map_err(|_| IdempotencyFileError::Corrupt)?;
    if document.version != 1 || document.entries.len() > CAPACITY {
        return Err(IdempotencyFileError::Corrupt);
    }
    Ok(document.entries)
}

fn parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

fn wall_millis(wall: SystemTime, age: Duration) -> Option<u64> {
    let stored_at = wall.checked_sub(age)?;
    let millis = stored_at.duration_since(UNIX_EPOCH).ok()?.as_millis();
    u64::try_from(millis).ok()
}

/// Advisory lock on a sidecar `rename` does not replace.
///
/// Callers that also hold the cache mutex take that mutex first.
struct FileLock {
    file: fs::File,
}

impl FileLock {
    fn acquire(path: &Path) -> Result<Self, IdempotencyFileError> {
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(lock_path(path))
            .map_err(|_| IdempotencyFileError::Unavailable)?;
        file.lock()
            .map_err(|_| IdempotencyFileError::Unavailable)?;
        Ok(Self { file })
    }
}

impl Drop for FileLock {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

fn lock_path(path: &Path) -> PathBuf {
    let mut name = std::ffi::OsString::from(".");
    name.push(path.file_name().unwrap_or(std::ffi::OsStr::new("idempotency")));
    name.push(".lock");
    parent_dir(path).join(name)
}

#[cfg(test)]
pub(crate) fn hold_idempotency_lock(
    path: &Path,
) -> Result<impl Drop + Send, IdempotencyFileError> {
    FileLock::acquire(path)
}

/// Replaces `path` only after the temp file is fully written. A failed write
/// removes that temp file and leaves the previous target in place.
///
/// The sidecar lock is taken before the temp file is created and held through
/// `rename` or the failed write. A lock refusal does not create, replace, or
/// delete the target.
fn replace_file(path: &Path, bytes: &[u8]) {
    let Ok(_lock) = FileLock::acquire(path) else {
        return;
    };
    write_replaced(path, bytes);
}

/// Writes `path` without taking the sidecar. The caller already excludes
/// other processes, or has just acquired the sidecar in [`replace_file`].
fn write_replaced(path: &Path, bytes: &[u8]) {
    let token = TEMP_TOKEN.fetch_add(1, Ordering::Relaxed);
    let temp = parent_dir(path).join(format!(".idempotency-{}.{token}.tmp", std::process::id()));
    let mut file = match fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temp)
    {
        Ok(file) => file,
        Err(_) => return,
    };
    if file
        .write_all(bytes)
        .and_then(|()| file.sync_all())
        .is_err()
    {
        drop(file);
        let _ = fs::remove_file(&temp);
        return;
    }
    drop(file);
    if fs::rename(&temp, path).is_err() {
        let _ = fs::remove_file(&temp);
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::atomic::AtomicBool, thread};

    use super::*;

    fn key(text: &str) -> IdempotencyKey {
        IdempotencyKey::try_from(text).expect("key")
    }

    #[test]
    fn cancelled_attempt_does_not_overwrite_the_next_one() {
        let mut cache = Cache::new();
        let key = key("same");
        let Begin::Lead(first) = cache.begin(key.clone(), "charge".into(), Some("{}".into()))
        else {
            panic!("first lead");
        };
        let Begin::Wait(mut waiting) = cache.begin(key.clone(), "charge".into(), Some("{}".into()))
        else {
            panic!("waiter");
        };
        assert!(waiting.try_recv().is_err());
        let waiters = cache.abandon(&key, first);
        deliver(waiters, Outcome::Lost);
        assert!(matches!(waiting.try_recv(), Ok(Outcome::Lost)));

        let Begin::Lead(second) = cache.begin(key.clone(), "charge".into(), Some("{}".into()))
        else {
            panic!("second lead");
        };
        assert!(cache.finish(&key, first, b"old".to_vec()).is_empty());
        let Begin::Wait(_) = cache.begin(key.clone(), "charge".into(), Some("{}".into())) else {
            panic!("second attempt still in flight");
        };
        let waiters = cache.finish(&key, second, b"new".to_vec());
        assert_eq!(waiters.len(), 1);
        let Begin::Replay(bytes) = cache.begin(key, "charge".into(), Some("{}".into())) else {
            panic!("stored");
        };
        assert_eq!(bytes, b"new");
    }

    #[test]
    fn different_body_does_not_replace_the_slot() {
        let mut cache = Cache::new();
        let key = key("same");
        let Begin::Lead(attempt) =
            cache.begin(key.clone(), "charge".into(), Some("{\"a\":1}".into()))
        else {
            panic!("lead");
        };
        assert!(matches!(
            cache.begin(key.clone(), "charge".into(), Some("{\"a\":2}".into())),
            Begin::Conflict
        ));
        assert!(matches!(
            cache.begin(key.clone(), "charge".into(), Some("{\"a\":1}".into())),
            Begin::Wait(_)
        ));
        cache.finish(&key, attempt, b"leader".to_vec());
        assert!(matches!(
            cache.begin(key.clone(), "charge".into(), Some("{\"a\":2}".into())),
            Begin::Conflict
        ));
        let Begin::Replay(bytes) = cache.begin(key, "charge".into(), Some("{\"a\":1}".into()))
        else {
            panic!("replay");
        };
        assert_eq!(bytes, b"leader");
    }

    #[test]
    fn in_flight_is_not_evicted_when_the_map_is_full() {
        let mut cache = Cache::new();
        for index in 0..CAPACITY {
            let Begin::Lead(_) = cache.begin(key(&format!("k{index}")), "charge".into(), None)
            else {
                panic!("lead {index}");
            };
        }
        assert!(matches!(
            cache.begin(key("overflow"), "charge".into(), None),
            Begin::Full
        ));
        // `k0` took attempt 1. Storing it does not free a slot.
        let stored = key("k0");
        assert!(cache.finish(&stored, 1, b"done".to_vec()).is_empty());
        assert!(matches!(
            cache.begin(key("overflow"), "charge".into(), None),
            Begin::Storage
        ));
        let Begin::Wait(_) = cache.begin(key("k1"), "charge".into(), None) else {
            panic!("in-flight neighbour was removed");
        };
        let Begin::Replay(bytes) = cache.begin(stored, "charge".into(), None) else {
            panic!("stored key inside 60s");
        };
        assert_eq!(bytes, b"done");
    }

    #[test]
    fn expired_entries_keep_their_slots() {
        let mut cache = Cache::new();
        let stored_at = Instant::now();
        for index in 0..CAPACITY {
            let stored = key(&format!("k{index}"));
            let Begin::Lead(attempt) =
                cache.begin_at(stored.clone(), "charge".into(), None, stored_at)
            else {
                panic!("lead {index}");
            };
            cache.finish_at(&stored, attempt, b"body".to_vec(), stored_at);
        }
        let younger = stored_at + Duration::from_secs(59);
        let Begin::Replay(bytes) =
            cache.begin_at(key("k0"), "charge".into(), None, younger)
        else {
            panic!("younger than 60s");
        };
        assert_eq!(bytes, b"body");
        let later = stored_at + Duration::from_secs(60);
        assert!(matches!(
            cache.begin_at(key("k0"), "charge".into(), None, later),
            Begin::Storage
        ));
        assert!(matches!(
            cache.begin_at(key("overflow"), "charge".into(), None, later),
            Begin::Storage
        ));
        assert_eq!(cache.map.len(), CAPACITY);
    }

    #[test]
    fn stored_entry_expires_at_sixty_seconds() {
        let mut cache = Cache::new();
        let stored_key = key("ttl");
        let stored_at = Instant::now();
        let Begin::Lead(attempt) = cache.begin_at(
            stored_key.clone(),
            "charge".into(),
            Some("{}".into()),
            stored_at,
        ) else {
            panic!("lead");
        };
        cache.finish_at(&stored_key, attempt, b"kept".to_vec(), stored_at);
        let Begin::Replay(bytes) = cache.begin_at(
            stored_key.clone(),
            "charge".into(),
            Some("{}".into()),
            stored_at + Duration::from_secs(59),
        ) else {
            panic!("younger than 60s");
        };
        assert_eq!(bytes, b"kept");
        let expired_at = stored_at + Duration::from_secs(60);
        assert!(matches!(
            cache.begin_at(
                stored_key.clone(),
                "charge".into(),
                Some("{}".into()),
                expired_at,
            ),
            Begin::Storage
        ));
        assert!(matches!(
            cache.begin_at(stored_key.clone(), "other".into(), None, expired_at),
            Begin::Storage
        ));
        assert!(cache.map.contains_key(&stored_key));
        let Begin::Lead(_) =
            cache.begin_at(key("other-key"), "charge".into(), None, expired_at)
        else {
            panic!("a free slot still leads");
        };

        let flight = key("flight");
        let Begin::Lead(_) = cache.begin_at(flight.clone(), "charge".into(), None, stored_at)
        else {
            panic!("in flight");
        };
        let Begin::Wait(_) = cache.begin_at(
            flight,
            "charge".into(),
            None,
            stored_at + Duration::from_secs(60),
        ) else {
            panic!("in flight was purged");
        };
    }

    #[test]
    fn expired_file_entry_stays_storage_for_the_next_reader() {
        let dir = ScratchDir::new();
        let path = dir.join("cache.json");
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_millis();
        let stored_ms = u64::try_from(now_ms).expect("millis") - 60_000;
        let document = serde_json::json!({
            "version": 1,
            "entries": [{
                "key": "gone",
                "method": "charge",
                "params": null,
                "stored_ms": stored_ms,
                "body": "gone-body"
            }]
        });
        fs::write(&path, serde_json::to_vec(&document).expect("document")).expect("seed");
        let mut cache = Cache::load(&path).expect("load");
        assert!(matches!(
            cache.begin(key("gone"), "charge".into(), None),
            Begin::Storage
        ));
        assert!(matches!(
            cache.begin(key("gone"), "other".into(), Some("{}".into())),
            Begin::Storage
        ));
        let fresh = key("fresh");
        let Begin::Lead(attempt) = cache.begin(fresh.clone(), "charge".into(), None) else {
            panic!("free key did not lead");
        };
        cache.finish(&fresh, attempt, b"fresh-body".to_vec());
        let text = fs::read_to_string(&path).expect("rewritten");
        assert!(text.contains("gone"));
        assert!(text.contains("gone-body"));
        assert!(text.contains("fresh"));
        assert!(text.contains("fresh-body"));
        let mut second = Cache::load(&path).expect("second reader");
        assert!(matches!(
            second.begin(key("gone"), "charge".into(), None),
            Begin::Storage
        ));
        let Begin::Replay(bytes) = second.begin(fresh, "charge".into(), None) else {
            panic!("fresh key did not replay");
        };
        assert_eq!(bytes, b"fresh-body");
        assert_eq!(second.map.len(), 2);
    }

    #[test]
    fn wall_age_the_clock_cannot_hold_stays_expired() {
        let now = Instant::now();
        let (stored, wall_expired) = place_wall_age_with(now, TTL, None, None);
        assert!(wall_expired);
        assert_eq!(stored, now);
        let mut cache = Cache::new();
        let gone = key("gone");
        cache.map.insert(
            gone.clone(),
            Slot::Stored {
                method: "charge".into(),
                params: None,
                stored,
                wall_expired,
                bytes: b"secret".to_vec(),
            },
        );
        assert!(matches!(
            cache.begin(gone.clone(), "charge".into(), None),
            Begin::Storage
        ));
        assert!(matches!(
            cache.begin(gone.clone(), "other".into(), None),
            Begin::Storage
        ));
        assert!(cache.map.contains_key(&gone));

        let dir = ScratchDir::new();
        let path = dir.join("cache.json");
        let document = serde_json::json!({
            "version": 1,
            "entries": [{
                "key": "ancient",
                "method": "charge",
                "params": null,
                "stored_ms": 0,
                "body": "ancient-body"
            }]
        });
        fs::write(&path, serde_json::to_vec(&document).expect("document")).expect("seed");
        let mut loaded = Cache::load(&path).expect("load");
        assert!(matches!(
            loaded.begin(key("ancient"), "charge".into(), None),
            Begin::Storage
        ));
        let fresh = key("fresh");
        let Begin::Lead(attempt) = loaded.begin(fresh.clone(), "charge".into(), None) else {
            panic!("free key did not lead");
        };
        loaded.finish(&fresh, attempt, b"fresh-body".to_vec());
        let text = fs::read_to_string(&path).expect("rewritten");
        assert!(text.contains("ancient-body"));
        assert!(text.contains("fresh-body"));
        let written: serde_json::Value = serde_json::from_str(&text).expect("json");
        let ancient = written["entries"]
            .as_array()
            .expect("entries")
            .iter()
            .find(|entry| entry["key"] == "ancient")
            .expect("ancient entry");
        let written_ms = ancient["stored_ms"].as_u64().expect("stored_ms");
        let now_ms = u64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock")
                .as_millis(),
        )
        .expect("millis");
        assert!(
            now_ms.saturating_sub(written_ms) >= 60_000,
            "rewrite made the expired row young: {written_ms}"
        );
        let mut second = Cache::load(&path).expect("second reader");
        assert!(matches!(
            second.begin(key("ancient"), "charge".into(), None),
            Begin::Storage
        ));
        let Begin::Replay(bytes) = second.begin(fresh, "charge".into(), None) else {
            panic!("fresh key did not replay");
        };
        assert_eq!(bytes, b"fresh-body");
    }

    #[test]
    fn memory_cache_does_not_create_a_file() {
        let dir = ScratchDir::new();
        let mut cache = Cache::new();
        assert!(cache.file.is_none());
        let stored = key("retry-1");
        let Begin::Lead(attempt) =
            cache.begin(stored.clone(), "charge".into(), Some("{}".into()))
        else {
            panic!("lead");
        };
        cache.finish(&stored, attempt, b"body".to_vec());
        assert!(fs::read_dir(&dir.0).unwrap().next().is_none());
    }

    #[test]
    fn load_releases_the_lock_before_it_returns() {
        let dir = ScratchDir::new();
        let path = dir.join("cache.json");
        let seed = br#"{"version":1,"entries":[]}"#;
        fs::write(&path, seed).unwrap();
        let cache = Cache::load(&path).expect("load");
        assert!(cache.file.is_some());
        let sidecar = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(lock_path(&path))
            .expect("sidecar");
        sidecar.try_lock().expect("load released the sidecar");
        assert_eq!(fs::read(&path).unwrap(), seed);
    }

    #[test]
    fn a_refused_lock_does_not_change_the_target() {
        let dir = ScratchDir::new();
        let path = dir.join("cache.json");
        let original = b"{not-json";
        fs::write(&path, original).unwrap();
        fs::create_dir(lock_path(&path)).unwrap();
        let Err(error) = Cache::load(&path) else {
            panic!("refused");
        };
        assert_eq!(error, IdempotencyFileError::Unavailable);
        assert_eq!(error.to_string(), "idempotency file is not available");
        assert!(!error.to_string().contains("retry-1"));
        assert_eq!(fs::read(&path).unwrap(), original);
        replace_file(&path, b"new");
        assert_eq!(fs::read(&path).unwrap(), original);

        let missing = dir.join("missing.json");
        fs::create_dir(lock_path(&missing)).unwrap();
        assert!(matches!(
            Cache::load(&missing),
            Err(IdempotencyFileError::Unavailable)
        ));
        assert!(!missing.exists());
        replace_file(&missing, b"new");
        assert!(!missing.exists());
        assert!(temp_names(&dir).is_empty());
    }

    #[test]
    fn replace_waits_until_the_sidecar_lock_is_released() {
        let dir = ScratchDir::new();
        let path = dir.join("cache.json");
        fs::write(&path, b"old").unwrap();
        let held = FileLock::acquire(&path).expect("hold");
        let writing = path.clone();
        let entered = AtomicBool::new(false);
        thread::scope(|scope| {
            let worker = scope.spawn(|| {
                entered.store(true, Ordering::SeqCst);
                replace_file(&writing, b"new");
            });
            let start = Instant::now();
            while !entered.load(Ordering::SeqCst) {
                assert!(
                    start.elapsed() < Duration::from_secs(2),
                    "writer did not start"
                );
                thread::sleep(Duration::from_millis(10));
            }
            let watch = Instant::now();
            while watch.elapsed() < Duration::from_millis(200) {
                assert_eq!(fs::read(&path).unwrap(), b"old");
                assert!(!worker.is_finished());
                thread::sleep(Duration::from_millis(20));
            }
            assert!(temp_names(&dir).is_empty());
            drop(held);
            worker.join().unwrap();
        });
        assert_eq!(fs::read(&path).unwrap(), b"new");
        assert!(lock_path(&path).is_file());
    }

    #[test]
    fn a_second_key_keeps_the_same_sidecar_lock() {
        let dir = ScratchDir::new();
        let path = dir.join("cache.json");
        let mut cache = Cache::load(&path).expect("load");
        let first = key("one");
        let second = key("two");
        let Begin::Lead(first_attempt) = cache.begin(first.clone(), "charge".into(), None) else {
            panic!("first lead");
        };
        let Begin::Lead(second_attempt) = cache.begin(second.clone(), "charge".into(), None) else {
            panic!("second key took another descriptor");
        };
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let probe = path.clone();
        let entered = AtomicBool::new(false);
        thread::scope(|scope| {
            scope.spawn(|| {
                entered.store(true, Ordering::SeqCst);
                FileLock::acquire(&probe).expect("sidecar released");
                let _ = done_tx.send(());
            });
            let start = Instant::now();
            while !entered.load(Ordering::SeqCst) {
                assert!(start.elapsed() < Duration::from_secs(2), "probe did not start");
                thread::sleep(Duration::from_millis(10));
            }
            thread::sleep(Duration::from_millis(50));
            assert!(
                done_rx.try_recv().is_err(),
                "sidecar was free while two attempts were in flight"
            );
            cache.finish(&first, first_attempt, b"a".to_vec());
            thread::sleep(Duration::from_millis(50));
            assert!(
                done_rx.try_recv().is_err(),
                "first Stored released the sidecar"
            );
            let text = fs::read_to_string(&path).expect("partial file");
            assert!(text.contains("\"one\""));
            assert!(!text.contains("InFlight"));
            assert!(!text.contains("connection_id"));
            cache.finish(&second, second_attempt, b"b".to_vec());
            done_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("sidecar released after the second key");
        });
        let text = fs::read_to_string(&path).expect("both stored");
        assert!(text.contains("\"one\""));
        assert!(text.contains("\"two\""));
        assert!(!text.contains("InFlight"));
    }

    #[test]
    fn abandon_releases_the_sidecar_without_writing() {
        let dir = ScratchDir::new();
        let path = dir.join("cache.json");
        let mut cache = Cache::load(&path).expect("load");
        let stored = key("one");
        let Begin::Lead(attempt) = cache.begin(stored.clone(), "charge".into(), None) else {
            panic!("lead");
        };
        assert!(!path.exists());
        cache.abandon(&stored, attempt);
        assert!(!path.exists());
        FileLock::acquire(&path).expect("abandon released the sidecar");
    }

    #[test]
    fn sidecar_wait_does_not_shift_a_living_stored() {
        let dir = ScratchDir::new();
        let path = dir.join("cache.json");
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_millis();
        let stored_ms = u64::try_from(now_ms).expect("millis") - 10_000;
        let document = serde_json::json!({
            "version": 1,
            "entries": [{
                "key": "live",
                "method": "charge",
                "params": null,
                "stored_ms": stored_ms,
                "body": "kept"
            }]
        });
        let pretty = format!("{document:#}\n");
        fs::write(&path, &pretty).expect("seed");
        let mut cache = Cache::load(&path).expect("load");
        let gone = key("gone");
        cache.map.insert(
            gone,
            Slot::Stored {
                method: "charge".into(),
                params: None,
                stored: Instant::now()
                    .checked_sub(Duration::from_secs(120))
                    .expect("instant"),
                wall_expired: false,
                bytes: b"old".to_vec(),
            },
        );
        let held = FileLock::acquire(&path).expect("hold");
        let started = AtomicBool::new(false);
        thread::scope(|scope| {
            let worker = scope.spawn(|| {
                started.store(true, Ordering::SeqCst);
                let fresh = key("fresh");
                let Begin::Lead(attempt) = cache.begin(fresh.clone(), "charge".into(), None)
                else {
                    panic!("fresh key did not lead");
                };
                let live = key("live");
                let Slot::Stored { stored, bytes, .. } = cache.map.get(&live).expect("live stayed")
                else {
                    panic!("live was not stored");
                };
                assert_eq!(bytes, b"kept");
                let memory_age = Instant::now().saturating_duration_since(*stored);
                let wall_age = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .expect("clock")
                    .saturating_sub(Duration::from_millis(stored_ms));
                let skew = memory_age.abs_diff(wall_age);
                assert!(
                    skew < Duration::from_millis(150),
                    "wait was added to Stored age: skew {skew:?} memory {memory_age:?} wall {wall_age:?}"
                );
                cache.finish(&fresh, attempt, b"fresh-body".to_vec());
                let text = fs::read_to_string(&path).expect("rewritten");
                assert!(!text.contains('\n'), "finish did not rewrite the file");
                assert!(text.contains("kept"));
                assert!(text.contains("fresh"));
                assert!(!text.contains("gone"));
                assert!(!text.contains("InFlight"));
                let written: serde_json::Value = serde_json::from_str(&text).expect("json");
                let entries = written["entries"].as_array().expect("entries");
                assert_eq!(entries.len(), 2);
                let live_entry = entries
                    .iter()
                    .find(|entry| entry["key"] == "live")
                    .expect("live entry");
                let written_ms = live_entry["stored_ms"].as_u64().expect("stored_ms");
                assert!(
                    written_ms.abs_diff(stored_ms) < 150,
                    "rewrite shifted stored_ms by {} ms",
                    written_ms.abs_diff(stored_ms)
                );
                let Begin::Replay(again) = cache.begin(live, "charge".into(), None) else {
                    panic!("living key ran the handler");
                };
                assert_eq!(again, b"kept");
            });
            let start = Instant::now();
            while !started.load(Ordering::SeqCst) {
                assert!(start.elapsed() < Duration::from_secs(2), "worker did not start");
                thread::sleep(Duration::from_millis(10));
            }
            thread::sleep(Duration::from_millis(300));
            drop(held);
            worker.join().unwrap();
        });
    }

    #[test]
    fn a_refused_acquire_does_not_lead() {
        let dir = ScratchDir::new();
        let path = dir.join("cache.json");
        let original = br#"{"version":1,"entries":[]}"#;
        fs::write(&path, original).unwrap();
        let mut cache = Cache::load(&path).expect("load");
        fs::remove_file(lock_path(&path)).unwrap();
        fs::create_dir(lock_path(&path)).unwrap();
        let begun = cache.begin(key("refused"), "charge".into(), None);
        let Begin::Wait(mut waiting) = begun else {
            panic!("refused lock returned a leader");
        };
        assert!(matches!(
            waiting.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        ));
        assert!(cache.map.is_empty());
        assert_eq!(fs::read(&path).unwrap(), original);
        assert!(temp_names(&dir).is_empty());

        let mut memory = Cache::new();
        let Begin::Lead(_) = memory.begin(key("mem"), "charge".into(), None) else {
            panic!("memory cache did not lead");
        };
    }

    #[test]
    fn two_processes_one_key_replay_the_stored_body() {
        if let Ok(role) = std::env::var("JSON_RPC_IDEM_ROLE") {
            run_process_role(&role);
            return;
        }
        let dir = ScratchDir::new();
        let path = dir.join("cache.json");
        let mut leader = spawn_role("leader", &path, &dir.0);
        wait_marker(&dir.0, "leader-loaded", &mut [&mut leader]);
        let mut follower = spawn_role("follower", &path, &dir.0);
        wait_marker(&dir.0, "follower-loaded", &mut [&mut leader, &mut follower]);
        write_marker(&dir.0, "go-leader");
        wait_marker(&dir.0, "leading", &mut [&mut leader, &mut follower]);
        write_marker(&dir.0, "go-follower");
        let watch = Instant::now();
        while watch.elapsed() < Duration::from_millis(200) {
            assert!(
                leader.try_wait().expect("leader").is_none(),
                "leader exited before release\n{}",
                role_logs(&dir.0)
            );
            assert!(
                follower.try_wait().expect("follower").is_none(),
                "follower passed begin before Stored was visible\n{}",
                role_logs(&dir.0)
            );
            if path.exists() {
                let bytes = fs::read(&path).expect("target");
                assert!(
                    !bytes.windows(b"stored-body".len()).any(|window| window == b"stored-body"),
                    "Stored was visible while the leader still held the sidecar"
                );
            }
            thread::sleep(Duration::from_millis(20));
        }
        write_marker(&dir.0, "release");
        let leader_status = wait_child(&mut leader, &dir.0);
        let follower_status = wait_child(&mut follower, &dir.0);
        assert!(leader_status.success(), "leader\n{}", role_logs(&dir.0));
        assert!(
            follower_status.success(),
            "follower\n{}",
            role_logs(&dir.0)
        );
        let leader_out = fs::read_to_string(dir.join("leader.out")).expect("leader out");
        let follower_out = fs::read_to_string(dir.join("follower.out")).expect("follower out");
        assert_eq!(leader_out, "handler=1 bytes=stored-body\n");
        assert_eq!(follower_out, "handler=0 bytes=stored-body\n");
        let text = fs::read_to_string(&path).expect("stored file");
        assert_eq!(text.matches("stored-body").count(), 1);
        assert!(!text.contains("InFlight"));
        assert!(!text.contains("connection_id"));
        println!("leader {leader_out}follower {follower_out}");
    }

    fn run_process_role(role: &str) {
        let path = PathBuf::from(std::env::var("JSON_RPC_IDEM_PATH").expect("path"));
        let dir = PathBuf::from(std::env::var("JSON_RPC_IDEM_DIR").expect("dir"));
        match role {
            "leader" => run_leader(&path, &dir),
            "follower" => run_follower(&path, &dir),
            _ => panic!("unknown role"),
        }
    }

    fn run_leader(path: &Path, dir: &Path) {
        let mut cache = Cache::load(path).expect("leader load");
        write_marker(dir, "leader-loaded");
        wait_marker(dir, "go-leader", &mut []);
        let stored = key("same");
        let Begin::Lead(attempt) = cache.begin(stored.clone(), "charge".into(), Some("{}".into()))
        else {
            panic!("leader did not lead");
        };
        write_marker(dir, "leading");
        wait_marker(dir, "release", &mut []);
        cache.finish(&stored, attempt, b"stored-body".to_vec());
        let text = fs::read_to_string(path).expect("leader file");
        assert!(text.contains("stored-body"));
        assert!(!text.contains("InFlight"));
        assert!(!text.contains("connection_id"));
        fs::write(dir.join("leader.out"), b"handler=1 bytes=stored-body\n").expect("leader out");
    }

    fn run_follower(path: &Path, dir: &Path) {
        let mut cache = Cache::load(path).expect("follower load");
        write_marker(dir, "follower-loaded");
        wait_marker(dir, "go-follower", &mut []);
        let stored = key("same");
        match cache.begin(stored, "charge".into(), Some("{}".into())) {
            Begin::Replay(bytes) => assert_eq!(bytes, b"stored-body"),
            Begin::Lead(_) => panic!("follower became leader"),
            Begin::Wait(_) => panic!("follower waited inside one process"),
            Begin::Conflict => panic!("follower conflict"),
            Begin::Full => panic!("follower full"),
            Begin::Storage => panic!("follower storage"),
        }
        fs::write(dir.join("follower.out"), b"handler=0 bytes=stored-body\n").expect("follower out");
    }

    fn spawn_role(role: &str, path: &Path, dir: &Path) -> std::process::Child {
        let stdout = fs::File::create(dir.join(format!("{role}.stdout"))).expect("stdout");
        let stderr = fs::File::create(dir.join(format!("{role}.stderr"))).expect("stderr");
        std::process::Command::new(std::env::current_exe().expect("test exe"))
            .arg("--exact")
            .arg("idempotency::tests::two_processes_one_key_replay_the_stored_body")
            .arg("--test-threads=1")
            .env("JSON_RPC_IDEM_ROLE", role)
            .env("JSON_RPC_IDEM_PATH", path)
            .env("JSON_RPC_IDEM_DIR", dir)
            .stdout(stdout)
            .stderr(stderr)
            .spawn()
            .expect("spawn")
    }

    fn write_marker(dir: &Path, name: &str) {
        fs::write(dir.join(name), b"1").expect("marker");
    }

    fn wait_marker(dir: &Path, name: &str, children: &mut [&mut std::process::Child]) {
        let path = dir.join(name);
        let start = Instant::now();
        while !path.exists() {
            for child in children.iter_mut() {
                if let Some(status) = child.try_wait().expect("child") {
                    panic!("child exited {status} waiting for {name}\n{}", role_logs(dir));
                }
            }
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "timed out waiting for {name}\n{}",
                role_logs(dir)
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn wait_child(child: &mut std::process::Child, dir: &Path) -> std::process::ExitStatus {
        let start = Instant::now();
        loop {
            if let Some(status) = child.try_wait().expect("child") {
                return status;
            }
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "child hung\n{}",
                role_logs(dir)
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn role_logs(dir: &Path) -> String {
        let mut text = String::new();
        for name in ["leader.stderr", "leader.stdout", "follower.stderr", "follower.stdout"] {
            let path = dir.join(name);
            if let Ok(body) = fs::read_to_string(&path) {
                text.push_str(name);
                text.push('\n');
                text.push_str(&body);
                text.push('\n');
            }
        }
        text
    }

    fn temp_names(dir: &ScratchDir) -> Vec<std::ffi::OsString> {
        fs::read_dir(&dir.0)
            .unwrap()
            .filter_map(|entry| {
                let name = entry.unwrap().file_name();
                name.to_string_lossy()
                    .ends_with(".tmp")
                    .then_some(name)
            })
            .collect()
    }

    struct ScratchDir(PathBuf);

    impl ScratchDir {
        fn new() -> Self {
            let n = TEMP_TOKEN.fetch_add(1, Ordering::Relaxed);
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|elapsed| elapsed.as_nanos())
                .unwrap_or(0);
            let path = std::env::temp_dir().join(format!(
                "json-rpc-idem-lock-{}-{nanos}-{n}",
                std::process::id()
            ));
            fs::create_dir_all(&path).expect("scratch");
            Self(path)
        }

        fn join(&self, name: &str) -> PathBuf {
            self.0.join(name)
        }
    }

    impl Drop for ScratchDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}
