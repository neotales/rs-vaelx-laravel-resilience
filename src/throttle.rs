//! HTTP rate-limiting middleware and cache store adapters powered by [`neotales_resilience`].
//!
//! Provides GCRA route rate limiting (`per_second`, `per_minute`, `per_hour`, `per_day`,
//! `try_per`, compound `.and(...)` limits, `.bucket(...)`, `.by(...)`, `.by_fn(...)`, `.global()`,
//! and `.on_denied(...)` hooks) backed either by a bounded in-memory store or any atomic
//! CAS-capable [`laravel::cache::Store`] (such as `DbapiCacheStore`).
//!
//! # Key differences and requirements
//!
//! - **IP partitioning requires peer info:** [`VaelThrottle`] defaults to keying by client IP via
//!   `request.ip()`. Ensure your Axum/Laravel server attaches `ConnectInfo<SocketAddr>` or
//!   configures `MiddlewareConfig::trust_proxies`; otherwise `request.ip()` falls back to
//!   `0.0.0.0` and all callers share one bucket. Use `.by(...)` or `.by_fn(...)` to key by user,
//!   tenant, or API key.
//! - **Compound quotas are sequential, not atomic:** [`VaelThrottle::and`] evaluates limits via
//!   [`GcraRateLimiter::attempt_sequential`]. Earlier charges remain consumed if a later limit
//!   denies or errors; no automatic refund is attempted.
//! - **Distributed stores require atomic CAS and synchronized clocks:** [`CacheRateLimitStore`]
//!   requires a [`laravel::cache::Store`] implementing atomic `compare_and_swap` (do not use
//!   stores such as `DiscardStore` or non-CAS backends) and participants sharing a Unix-nanosecond
//!   clock domain with bounded skew.

use std::fmt::{self, Write as _};
use std::net::IpAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use laravel::axum::Json;
use laravel::axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use laravel::axum::response::IntoResponse as _;
use laravel::cache::Store;
use laravel::http::{Middleware, Next, Request, Response};
use neotales_resilience::{
    GcraLimit, GcraRateLimiter, InMemoryRateLimitStore, InvalidPolicy, Quota, RateLimitError,
    RateLimitSleeper, RateLimitStore, RateLimitStoreError, SequentialCause, SequentialDecision,
    StoreFuture, SystemWallClock, TooManyAttempts, WallClock,
};
use serde_json::json;
use sha2::{Digest, Sha256};

const KEY_NAMESPACE_VERSION: &[u8] = b"vael_throttle:v1";

fn default_memory_store() -> Arc<dyn RateLimitStore> {
    static STORE: OnceLock<Arc<dyn RateLimitStore>> = OnceLock::new();
    Arc::clone(STORE.get_or_init(|| Arc::new(InMemoryRateLimitStore::new())))
}

/// [`RateLimitSleeper`] backed by [`tokio::time::sleep`] for CAS retry backoff.
#[derive(Clone, Copy, Debug, Default)]
pub struct TokioRateLimitSleeper;

impl RateLimitSleeper for TokioRateLimitSleeper {
    fn sleep(&self, duration: Duration) -> StoreFuture<'_, ()> {
        Box::pin(async move {
            if !duration.is_zero() {
                tokio::time::sleep(duration).await;
            }
        })
    }
}

/// Adapts any atomic CAS-capable [`laravel::cache::Store`] (such as `DbapiCacheStore` or
/// `MemoryStore`) into a [`neotales_resilience::RateLimitStore`].
///
/// Keys are hashed with full 256-bit SHA-256 and non-zero TTLs are rounded up and padded by one
/// extra second so coarse 1-second-resolution backing stores (such as `DbapiCacheStore`) never
/// expire active debt early across second boundaries.
#[derive(Clone)]
pub struct CacheRateLimitStore<S> {
    store: Arc<S>,
    prefix: String,
}

impl<S> fmt::Debug for CacheRateLimitStore<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CacheRateLimitStore")
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

impl<S: Store> CacheRateLimitStore<S> {
    /// Wraps `store` using `"rate_limit:"` key prefixing.
    #[must_use]
    pub fn new(store: Arc<S>) -> Self {
        Self {
            store,
            prefix: "rate_limit:".to_owned(),
        }
    }

    /// Sets a custom key prefix.
    #[must_use]
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    fn hashed_key(&self, key: &str) -> String {
        let digest = Sha256::digest(key.as_bytes());
        let mut hex = String::with_capacity(self.prefix.len() + 64);
        hex.push_str(&self.prefix);
        for byte in digest {
            let _ = write!(hex, "{byte:02x}");
        }
        hex
    }

    fn pad_ttl(ttl: Duration) -> Duration {
        if ttl.is_zero() {
            return Duration::ZERO;
        }
        let ceil_secs = ttl
            .as_secs()
            .saturating_add(u64::from(ttl.subsec_nanos() > 0));
        Duration::from_secs(ceil_secs.saturating_add(1))
    }
}

impl<S: Store> RateLimitStore for CacheRateLimitStore<S> {
    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> StoreFuture<'a, Result<Option<String>, RateLimitStoreError>> {
        let full_key = self.hashed_key(key);
        Box::pin(async move {
            self.store
                .get(&full_key)
                .await
                .map_err(|_| RateLimitStoreError::new("rate limit cache store read failed"))
        })
    }

    fn compare_and_swap<'a>(
        &'a self,
        key: &'a str,
        current: Option<&'a str>,
        new: String,
        ttl: Duration,
    ) -> StoreFuture<'a, Result<bool, RateLimitStoreError>> {
        let full_key = self.hashed_key(key);
        let padded_ttl = Self::pad_ttl(ttl);
        Box::pin(async move {
            self.store
                .compare_and_swap(&full_key, current, new, padded_ttl)
                .await
                .map_err(|_| {
                    RateLimitStoreError::new("rate limit cache store compare-and-swap failed")
                })
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Result<(), RateLimitStoreError>> {
        let full_key = self.hashed_key(key);
        Box::pin(async move {
            let _ =
                self.store.forget(&full_key).await.map_err(|_| {
                    RateLimitStoreError::new("rate limit cache store delete failed")
                })?;
            Ok(())
        })
    }
}

type KeyExtractor = Arc<dyn Fn(&Request) -> String + Send + Sync>;
type DeniedHook = Arc<dyn Fn() + Send + Sync>;

#[derive(Clone)]
enum ThrottleKey {
    ClientIp,
    Global,
    Custom(String),
    Extractor(KeyExtractor),
}

/// Laravel HTTP middleware enforcing [`neotales_resilience::GcraLimit`] constraints via GCRA.
///
/// Defaults to client IP partitioning via `request.ip()`; attach `ConnectInfo<SocketAddr>` or
/// configure `trust_proxies` so callers do not collapse onto `0.0.0.0`.
#[derive(Clone)]
pub struct VaelThrottle {
    limits: Vec<GcraLimit>,
    bucket: Option<String>,
    key: ThrottleKey,
    store: Arc<dyn RateLimitStore>,
    clock: Arc<dyn WallClock>,
    on_denied: Option<DeniedHook>,
}

impl fmt::Debug for VaelThrottle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VaelThrottle")
            .field("limits", &self.limits)
            .field("bucket", &self.bucket)
            .field("has_on_denied", &self.on_denied.is_some())
            .finish_non_exhaustive()
    }
}

impl VaelThrottle {
    /// Builds a throttle middleware from a validated [`GcraLimit`].
    #[must_use]
    pub fn new(limit: GcraLimit) -> Self {
        Self {
            limits: vec![limit],
            bucket: None,
            key: ThrottleKey::ClientIp,
            store: default_memory_store(),
            clock: Arc::new(SystemWallClock),
            on_denied: None,
        }
    }

    /// Limits each client IP to `max` requests per second.
    ///
    /// Requires peer IP information (`ConnectInfo<SocketAddr>` or `trust_proxies`), otherwise all
    /// requests share `0.0.0.0`.
    ///
    /// # Panics
    ///
    /// Panics if `max == 0`.
    #[must_use]
    #[track_caller]
    pub fn per_second(max: u32) -> Self {
        Self::new(GcraLimit::per_second(max).expect("rate limit max must be > 0"))
    }

    /// Limits each client IP to `max` requests per minute.
    ///
    /// # Panics
    ///
    /// Panics if `max == 0`.
    #[must_use]
    #[track_caller]
    pub fn per_minute(max: u32) -> Self {
        Self::new(GcraLimit::per_minute(max).expect("rate limit max must be > 0"))
    }

    /// Limits each client IP to `max` requests per hour.
    ///
    /// # Panics
    ///
    /// Panics if `max == 0`.
    #[must_use]
    #[track_caller]
    pub fn per_hour(max: u32) -> Self {
        Self::new(GcraLimit::per_hour(max).expect("rate limit max must be > 0"))
    }

    /// Limits each client IP to `max` requests per day.
    ///
    /// # Panics
    ///
    /// Panics if `max == 0`.
    #[must_use]
    #[track_caller]
    pub fn per_day(max: u32) -> Self {
        Self::new(GcraLimit::per_day(max).expect("rate limit max must be > 0"))
    }

    /// Limits each client IP to `max` requests within `span`.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidPolicy`] if `max == 0`, `span` is zero, `span` is finer than one
    /// nanosecond per cell, or the conservative horizon exceeds `u64::MAX` nanoseconds.
    pub fn try_per(max: u32, span: Duration) -> Result<Self, InvalidPolicy> {
        Ok(Self::new(GcraLimit::per(max, span)?))
    }

    /// Adds an additional [`GcraLimit`]; requests must satisfy every distinct limit sequentially.
    ///
    /// Identical `(max, span)` constraints are deduplicated so they are charged once. Earlier
    /// accepted charges remain consumed if a later constraint denies or fails.
    #[must_use]
    pub fn and(mut self, limit: GcraLimit) -> Self {
        self.limits.push(limit);
        self.limits.sort_by_key(|l| (l.span(), l.max()));
        self.limits
            .dedup_by(|a, b| a.max() == b.max() && a.span() == b.span());
        self
    }

    /// Names the shared bucket for these limits.
    #[must_use]
    pub fn bucket(mut self, bucket: impl Into<String>) -> Self {
        self.bucket = Some(bucket.into());
        self
    }

    /// Keys every request by a fixed partition string instead of client IP.
    #[must_use]
    pub fn by(mut self, key: impl Into<String>) -> Self {
        self.key = ThrottleKey::Custom(key.into());
        self
    }

    /// Computes a per-request partition key (for example, tenant, API key, or authenticated user ID).
    #[must_use]
    pub fn by_fn<F>(mut self, extractor: F) -> Self
    where
        F: Fn(&Request) -> String + Send + Sync + 'static,
    {
        self.key = ThrottleKey::Extractor(Arc::new(extractor));
        self
    }

    /// Applies one global limit across all callers.
    #[must_use]
    pub fn global(mut self) -> Self {
        self.key = ThrottleKey::Global;
        self
    }

    /// Replaces the backing [`RateLimitStore`] (defaults to a process-wide bounded
    /// [`InMemoryRateLimitStore`]).
    #[must_use]
    pub fn with_store(mut self, store: Arc<dyn RateLimitStore>) -> Self {
        self.store = store;
        self
    }

    /// Replaces the [`WallClock`] used for GCRA evaluation and `x-ratelimit-reset` headers.
    ///
    /// The limiter and its store must share the same Unix-nanosecond clock domain.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn WallClock>) -> Self {
        self.clock = clock;
        self
    }

    /// Registers a hook invoked whenever a request is rejected with `429`.
    #[must_use]
    pub fn on_denied<F>(mut self, hook: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.on_denied = Some(Arc::new(hook));
        self
    }

    fn partition_hasher(&self, request: &Request) -> Sha256 {
        let mut hasher = Sha256::new();
        hasher.update(KEY_NAMESPACE_VERSION);

        if let Some(bucket) = &self.bucket {
            hash_tagged_bytes(&mut hasher, b'B', bucket.as_bytes());
        } else {
            hasher.update(*b"L");
            let count = u64::try_from(self.limits.len()).unwrap_or(u64::MAX);
            hasher.update(count.to_le_bytes());
            for limit in &self.limits {
                hasher.update(limit.max().to_le_bytes());
                hasher.update(limit.span().as_nanos().to_le_bytes());
            }
        }

        match &self.key {
            ThrottleKey::Global => hasher.update(*b"G"),
            ThrottleKey::Custom(custom) => {
                hash_tagged_bytes(&mut hasher, b'C', custom.as_bytes());
            }
            ThrottleKey::Extractor(extract) => {
                let custom = extract(request);
                hash_tagged_bytes(&mut hasher, b'F', custom.as_bytes());
            }
            ThrottleKey::ClientIp => match request.ip() {
                IpAddr::V4(v4) => hash_tagged_bytes(&mut hasher, b'4', &v4.octets()),
                IpAddr::V6(v6) => hash_tagged_bytes(&mut hasher, b'6', &v6.octets()),
            },
        }
        hasher
    }

    fn limit_keys(&self, request: &Request) -> Vec<(String, GcraLimit)> {
        let base = self.partition_hasher(request);
        let mut unique_limits = self.limits.clone();
        unique_limits.sort_by_key(|l| (l.span(), l.max()));
        unique_limits.dedup_by(|a, b| a.max() == b.max() && a.span() == b.span());

        unique_limits
            .into_iter()
            .map(|limit| (hash_limit_key(&base, limit), limit))
            .collect()
    }
}

fn hash_tagged_bytes(hasher: &mut Sha256, tag: u8, bytes: &[u8]) {
    hasher.update([tag]);
    let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    hasher.update(len.to_le_bytes());
    hasher.update(bytes);
}

fn hash_limit_key(base: &Sha256, limit: GcraLimit) -> String {
    let mut hasher = base.clone();
    hasher.update(*b"K");
    hasher.update(limit.max().to_le_bytes());
    hasher.update(limit.span().as_nanos().to_le_bytes());
    let digest = hasher.finalize();

    // "vt1:" + 64 lowercase hex characters = 68 bytes (always <= 256-byte InMemoryStoreLimits).
    let mut key = String::with_capacity(4 + 64);
    key.push_str("vt1:");
    for byte in digest {
        let _ = write!(key, "{byte:02x}");
    }
    key
}

fn sanitize_rate_limit_error(err: &RateLimitError) -> &'static str {
    match err {
        RateLimitError::Store(RateLimitStoreError::CapacityExceeded) => {
            "rate limit store capacity exceeded"
        }
        RateLimitError::Store(RateLimitStoreError::KeyTooLarge) => {
            "rate limit store key exceeds byte limit"
        }
        RateLimitError::Store(RateLimitStoreError::ValueTooLarge) => {
            "rate limit store value exceeds byte limit"
        }
        RateLimitError::Store(_) => "rate limit store backend error",
        RateLimitError::ContentionExceeded { .. } => "rate limit CAS retry budget exhausted",
        RateLimitError::ClockOutOfRange => "rate limit clock or debt is out of range",
        RateLimitError::CorruptState => "rate limit stored timestamp is corrupt",
        RateLimitError::DuplicateKey => "rate limit configuration contains a duplicate key",
        _ => "rate limit evaluation failed",
    }
}

impl Middleware for VaelThrottle {
    async fn handle(&self, request: Request, next: Next) -> laravel::Result<Response> {
        let check_keys = self.limit_keys(&request);
        let check_refs: Vec<(&str, GcraLimit)> =
            check_keys.iter().map(|(k, l)| (k.as_str(), *l)).collect();

        let limiter = GcraRateLimiter::new(Arc::clone(&self.store))
            .with_clock(Arc::clone(&self.clock))
            .with_sleeper(Arc::new(TokioRateLimitSleeper));
        let decision = limiter
            .attempt_sequential(&check_refs)
            .await
            .map_err(|err| laravel::Error::msg(sanitize_rate_limit_error(&err)))?;

        match decision {
            SequentialDecision::Allowed(quotas) => {
                let tightest = quotas.into_iter().min_by_key(Quota::remaining);
                let mut response = next.run(request).await;
                if let Some(quota) = tightest {
                    apply_quota_headers(&mut response, quota);
                }
                Ok(response)
            }
            SequentialDecision::Incomplete {
                cause: SequentialCause::Denied(too_many),
                ..
            } => {
                if let Some(hook) = &self.on_denied {
                    hook();
                }
                let now_secs = self.clock.now_nanos() / 1_000_000_000;
                Ok(too_many_response(too_many, now_secs))
            }
            SequentialDecision::Incomplete {
                cause: SequentialCause::Error(err),
                ..
            } => Err(laravel::Error::msg(sanitize_rate_limit_error(&err))),
            _ => Err(laravel::Error::msg("rate limit decision unavailable")),
        }
    }
}

fn apply_quota_headers(response: &mut Response, quota: Quota) {
    let headers = response.headers_mut();
    let existing = headers
        .get("x-ratelimit-remaining")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u32>().ok());
    if existing.is_some_and(|rem| rem <= quota.remaining()) {
        return;
    }
    headers.insert("x-ratelimit-limit", HeaderValue::from(quota.limit()));
    headers.insert(
        "x-ratelimit-remaining",
        HeaderValue::from(quota.remaining()),
    );
}

fn too_many_response(too_many: TooManyAttempts, now_secs: u64) -> Response {
    let seconds = u64::try_from(too_many.retry_after().as_millis().div_ceil(1_000))
        .unwrap_or(u64::MAX)
        .max(1);
    let reset = now_secs.saturating_add(seconds);

    let mut headers = HeaderMap::new();
    headers.insert(header::RETRY_AFTER, HeaderValue::from(seconds));
    headers.insert("x-ratelimit-limit", HeaderValue::from(too_many.limit()));
    headers.insert("x-ratelimit-remaining", HeaderValue::from(0));
    headers.insert("x-ratelimit-reset", HeaderValue::from(reset));

    Response::from_http(
        (
            StatusCode::TOO_MANY_REQUESTS,
            headers,
            Json(json!({
                "error": "too_many_requests",
                "message": "Too Many Attempts.",
                "retry_after": seconds,
            })),
        )
            .into_response(),
    )
}
