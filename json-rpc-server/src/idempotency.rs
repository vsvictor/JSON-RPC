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
//! A read and a replace take an advisory operating-system lock on a sidecar in
//! the same directory. `rename` does not replace that sidecar, so the lock
//! outlives the target inode. The handler does not run while the lock is held.
//! The cache mutex is taken first; the sidecar lock is taken after it.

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
        bytes: Vec<u8>,
    },
}

/// What `begin` decided while the cache lock was held.
pub(crate) enum Begin {
    /// This call owns the attempt. Dropping it without [`Cache::finish`] cancels it.
    Lead(u64),
    /// Same body is already running. The handler must not run.
    Wait(oneshot::Receiver<Outcome>),
    /// Same body is already stored. TTL is left unchanged.
    Replay(Vec<u8>),
    /// The key is taken by a different body.
    Conflict,
    /// Every slot is `InFlight`. The handler must not run.
    Full,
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
            let key = IdempotencyKey::try_from(entry.key.as_str())
                .map_err(|_| IdempotencyFileError::Corrupt)?;
            let stored_at = UNIX_EPOCH
                .checked_add(Duration::from_millis(entry.stored_ms))
                .ok_or(IdempotencyFileError::Corrupt)?;
            let age = now_wall
                .duration_since(stored_at)
                .map_err(|_| IdempotencyFileError::Corrupt)?;
            if age >= TTL {
                continue;
            }
            let stored = now_instant.checked_sub(age).unwrap_or(now_instant);
            cache.map.insert(
                key,
                Slot::Stored {
                    method: entry.method,
                    params: entry.params,
                    stored,
                    bytes: entry.body.into_bytes(),
                },
            );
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
        let found = self.map.get(&key).map(|slot| match slot {
            Slot::InFlight {
                method: stored_method,
                params: stored_params,
                ..
            } => {
                if stored_method == &method && stored_params == &params {
                    Found::SameFlight
                } else {
                    Found::Other
                }
            }
            Slot::Stored {
                method: stored_method,
                params: stored_params,
                bytes,
                ..
            } => {
                if stored_method == &method && stored_params == &params {
                    Found::SameStored(bytes.clone())
                } else {
                    Found::Other
                }
            }
        });
        match found {
            Some(Found::SameStored(bytes)) => {
                self.store_changed(purged);
                Begin::Replay(bytes)
            }
            Some(Found::Other) => {
                self.store_changed(purged);
                Begin::Conflict
            }
            Some(Found::SameFlight) => {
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
                    // The InFlight entry is gone. The key is free: `Lead`, or `Full`.
                    self.lead(key, method, params, purged)
                }
            }
            None => self.lead(key, method, params, purged),
        }
    }

    fn lead(
        &mut self,
        key: IdempotencyKey,
        method: String,
        params: Option<String>,
        purged: bool,
    ) -> Begin {
        let evicted = match self.make_room() {
            Room::Full => {
                self.store_changed(purged);
                return Begin::Full;
            }
            Room::Evicted => true,
            Room::Open => false,
        };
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
        // A new `InFlight` is not stored. A purge or an eviction already changed `Stored`.
        self.store_changed(purged || evicted);
        Begin::Lead(attempt)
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
                bytes,
            },
        );
        self.persist();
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
        match self.map.remove(key) {
            Some(Slot::InFlight { waiters, .. }) => waiters,
            slot => {
                if let Some(slot) = slot {
                    self.map.insert(key.clone(), slot);
                }
                Vec::new()
            }
        }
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

    /// `true` when a `Stored` entry was removed. `InFlight` stays.
    fn purge(&mut self, now: Instant) -> bool {
        let before = self.map.len();
        self.map.retain(|_, slot| match slot {
            Slot::InFlight { .. } => true,
            Slot::Stored { stored, .. } => now.saturating_duration_since(*stored) < TTL,
        });
        self.map.len() != before
    }

    /// Makes one free slot by dropping the oldest `Stored` entry.
    fn make_room(&mut self) -> Room {
        if self.map.len() < CAPACITY {
            return Room::Open;
        }
        let oldest = self
            .map
            .iter()
            .filter_map(|(key, slot)| match slot {
                Slot::Stored { stored, .. } => Some((key.clone(), *stored)),
                Slot::InFlight { .. } => None,
            })
            .min_by_key(|(_, stored)| *stored)
            .map(|(key, _)| key);
        match oldest {
            Some(oldest) => {
                self.map.remove(&oldest);
                Room::Evicted
            }
            None => Room::Full,
        }
    }

    fn store_changed(&self, changed: bool) {
        if changed {
            self.persist();
        }
    }

    /// Writes `Stored` entries that are still inside the TTL. Disk errors stay here.
    ///
    /// The caller already holds the cache mutex. The sidecar lock is taken
    /// inside [`replace_file`] and dropped before this returns.
    fn persist(&self) {
        let Some(path) = &self.file else {
            return;
        };
        let document = FileDocument {
            version: 1,
            entries: self.stored_entries(),
        };
        let Ok(bytes) = serde_json::to_vec(&document) else {
            return;
        };
        replace_file(path, &bytes);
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
                bytes,
            } = slot
            else {
                continue;
            };
            let age = now.saturating_duration_since(*stored);
            if age >= TTL {
                continue;
            }
            let Ok(body) = std::str::from_utf8(bytes) else {
                continue;
            };
            let Some(stored_ms) = wall_millis(wall, age) else {
                continue;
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

enum Found {
    SameFlight,
    SameStored(Vec<u8>),
    Other,
}

enum Room {
    Open,
    Evicted,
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
        // `k0` took attempt 1. Storing it frees a slot. An in-flight neighbour stays.
        let stored = key("k0");
        assert!(cache.finish(&stored, 1, b"done".to_vec()).is_empty());
        let Begin::Lead(_) = cache.begin(key("overflow"), "charge".into(), None) else {
            panic!("stored entry frees one slot");
        };
        let Begin::Wait(_) = cache.begin(key("k1"), "charge".into(), None) else {
            panic!("in-flight neighbour was evicted");
        };
        assert!(matches!(
            cache.begin(stored, "charge".into(), None),
            Begin::Full
        ));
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
        let Begin::Lead(_) = cache.begin_at(
            stored_key,
            "charge".into(),
            Some("{}".into()),
            stored_at + Duration::from_secs(60),
        ) else {
            panic!("60s removes the stored entry");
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
