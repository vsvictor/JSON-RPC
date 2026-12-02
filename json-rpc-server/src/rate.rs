//! Token bucket for one unary registration.
//!
//! A zero `per_minute` or `burst` disables the bucket. `check` then succeeds
//! and does not store a key.

use std::{collections::HashMap, sync::Mutex, time::Instant};

use crate::{Dialect, RpcError, WireKind};

/// Millionths of one token. Refill uses this scale so a fraction of a minute
/// still adds credit.
const TOKEN_SCALE: u128 = 1_000_000;
const MICROS_PER_MINUTE: u128 = 60_000_000;

/// How fast one [`RateLimiter`] refills and how many calls it allows at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RateLimitConfig {
    /// Tokens added over one minute. Zero disables the limiter.
    pub per_minute: u64,
    /// Bucket size. Zero disables the limiter.
    pub burst: u64,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            per_minute: 10,
            burst: 5,
        }
    }
}

impl RateLimitConfig {
    /// Reads `{prefix}_PER_MINUTE` and `{prefix}_BURST` with [`crate::Settings::number`].
    ///
    /// A missing or blank key keeps [`Self::default`]: `10` and `5`. A present `0` stays `0`.
    ///
    /// # Errors
    ///
    /// [`crate::SettingsError`] when a present value is not an integer. The message names
    /// the full key and does not include the value.
    pub fn from_prefix(
        settings: &crate::Settings<'_>,
        prefix: &str,
    ) -> Result<Self, crate::SettingsError> {
        let defaults = Self::default();
        let per_minute = settings.number(&format!("{prefix}_PER_MINUTE"), defaults.per_minute)?;
        let burst = settings.number(&format!("{prefix}_BURST"), defaults.burst)?;
        Ok(Self { per_minute, burst })
    }
}

struct Bucket {
    /// Remaining credit in millionths of a token.
    tokens: u128,
    updated: Instant,
}

impl Bucket {
    fn full(burst: u64, now: Instant) -> Self {
        Self {
            tokens: u128::from(burst).saturating_mul(TOKEN_SCALE),
            updated: now,
        }
    }

    fn refill(&mut self, config: RateLimitConfig, now: Instant) {
        let elapsed = now.saturating_duration_since(self.updated).as_micros();
        let added = u128::from(config.per_minute)
            .saturating_mul(elapsed)
            .saturating_mul(TOKEN_SCALE)
            / MICROS_PER_MINUTE;
        let capacity = u128::from(config.burst).saturating_mul(TOKEN_SCALE);
        self.tokens = self.tokens.saturating_add(added).min(capacity);
        self.updated = now;
    }
}

/// One bucket per trimmed key.
pub struct RateLimiter {
    config: RateLimitConfig,
    buckets: Mutex<HashMap<String, Bucket>>,
}

impl RateLimiter {
    /// Limiter with its own buckets. `config` is fixed for the life of the value.
    pub fn new(config: RateLimitConfig) -> Self {
        Self {
            config,
            buckets: Mutex::new(HashMap::new()),
        }
    }

    /// Takes one token for `key`, or reports the request dialect's rate limit.
    ///
    /// `None`, an empty string, and a string of only whitespace succeed and do
    /// not touch a bucket. The same text after trimming shares one bucket.
    ///
    /// # Errors
    ///
    /// [`RpcError::for_dialect`] for [`WireKind::RateLimited`] when the bucket
    /// is empty. `"2.0"` is `-32004` with no `data`. `"3.0"` and `"4.0"` are
    /// `-32029` with `data.reason = "rate_limited"`.
    pub fn check(&self, key: Option<&str>, dialect: Dialect) -> Result<(), RpcError> {
        if self.config.per_minute == 0 || self.config.burst == 0 {
            return Ok(());
        }
        let Some(key) = key.map(str::trim).filter(|key| !key.is_empty()) else {
            return Ok(());
        };
        let mut buckets = lock(&self.buckets);
        let now = Instant::now();
        let bucket = buckets
            .entry(key.to_owned())
            .or_insert_with(|| Bucket::full(self.config.burst, now));
        bucket.refill(self.config, now);
        if bucket.tokens < TOKEN_SCALE {
            return Err(RpcError::for_dialect(dialect, WireKind::RateLimited));
        }
        bucket.tokens -= TOKEN_SCALE;
        Ok(())
    }
}

fn lock<T>(lock: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    match lock.lock() {
        Ok(guard) => guard,
        Err(poison) => poison.into_inner(),
    }
}
