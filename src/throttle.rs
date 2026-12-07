//! HTTP rate-limiting middleware and cache store adapters powered by [`neotales_resilience`].
//!
//! Provides full parity with `laravel::http::middleware::Throttle` (`per_second`, `per_minute`,
//! `per_hour`, `per_day`, `per`, compound `.and(...)` limits with automatic give-back, `.bucket(...)`,
//! `.by(...)`, `.global()`, plus custom key extractors and metrics callbacks) backed either by a
//! fast in-memory store or any [`laravel::cache::Store`] (such as `DbapiCacheStore`).

use std::fmt::{self, Write as _};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use laravel::axum::Json;
use laravel::axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use laravel::axum::response::IntoResponse as _;
use laravel::cache::Store;
use laravel::http::{Middleware, Next, Request, Response};
use neotales_resilience::{
    GcraRateLimiter, InMemoryRateLimitStore, InvalidPolicy, Quota, RateLimit, RateLimitSleeper,
    RateLimitStore, RateLimitStoreError, StoreFuture, TooManyAttempts,
};
use serde_json::json;
use sha2::{Digest, Sha256};

fn default_memory_store() -> Arc<dyn RateLimitStore> {
    static STORE: OnceLock<Arc<dyn RateLimitStore>> = OnceLock::new();
    Arc::clone(STORE.get_or_init(|| Arc::new(InMemoryRateLimitStore::new())))
}

/// [`RateLimitSleeper`] backed by [`tokio::time::sleep`] for jittered CAS retry backoff.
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

/// Adapts any [`laravel::cache::Store`] (such as `DbapiCacheStore` or `MemoryStore`) into a
/// [`neotales_resilience::RateLimitStore`].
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
        let mut hex = String::with_capacity(self.prefix.len() + 32);
        hex.push_str(&self.prefix);
        for byte in &digest[..16] {
            let _ = write!(hex, "{byte:02x}");
        }
        hex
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
                .map_err(|err| RateLimitStoreError::new(err.to_string()))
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
        Box::pin(async move {
            self.store
                .compare_and_swap(&full_key, current, new, ttl)
                .await
                .map_err(|err| RateLimitStoreError::new(err.to_string()))
        })
    }

    fn forget<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Result<(), RateLimitStoreError>> {
        let full_key = self.hashed_key(key);
        Box::pin(async move {
            let _ = self
                .store
                .forget(&full_key)
                .await
                .map_err(|err| RateLimitStoreError::new(err.to_string()))?;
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

/// Laravel HTTP middleware enforcing [`neotales_resilience::RateLimit`] constraints via GCRA.
#[derive(Clone)]
pub struct VaelThrottle {
    limits: Vec<RateLimit>,
    bucket: Option<String>,
    key: ThrottleKey,
    store: Arc<dyn RateLimitStore>,
    on_denied: Option<DeniedHook>,
}

impl fmt::Debug for VaelThrottle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VaelThrottle")
            .field("limits", &self.limits)
            .field("bucket", &self.bucket)
            .field("store", &self.store)
            .field("has_on_denied", &self.on_denied.is_some())
            .finish_non_exhaustive()
    }
}

impl VaelThrottle {
    /// Builds a throttle middleware from a validated [`RateLimit`].
    #[must_use]
    pub fn new(limit: RateLimit) -> Self {
        Self {
            limits: vec![limit],
            bucket: None,
            key: ThrottleKey::ClientIp,
            store: default_memory_store(),
            on_denied: None,
        }
    }

    /// Limits each client IP to `max` requests per second.
    ///
    /// # Panics
    /// Panics if `max == 0`.
    #[must_use]
    #[track_caller]
    pub fn per_second(max: u32) -> Self {
        Self::new(RateLimit::per_second(max).expect("rate limit max must be > 0"))
    }

    /// Limits each client IP to `max` requests per minute.
    ///
    /// # Panics
    /// Panics if `max == 0`.
    #[must_use]
    #[track_caller]
    pub fn per_minute(max: u32) -> Self {
        Self::new(RateLimit::per_minute(max).expect("rate limit max must be > 0"))
    }

    /// Limits each client IP to `max` requests per hour.
    ///
    /// # Panics
    /// Panics if `max == 0`.
    #[must_use]
    #[track_caller]
    pub fn per_hour(max: u32) -> Self {
        Self::new(RateLimit::per_hour(max).expect("rate limit max must be > 0"))
    }

    /// Limits each client IP to `max` requests per day.
    ///
    /// # Panics
    /// Panics if `max == 0`.
    #[must_use]
    #[track_caller]
    pub fn per_day(max: u32) -> Self {
        Self::new(RateLimit::per_day(max).expect("rate limit max must be > 0"))
    }

    /// Limits each client IP to `max` requests within `span`.
    ///
    /// # Errors
    /// Returns [`InvalidPolicy`] if `max == 0` or `span < 1ms`.
    pub fn try_per(max: u32, span: Duration) -> Result<Self, InvalidPolicy> {
        Ok(Self::new(RateLimit::per(max, span)?))
    }

    /// Adds an additional [`RateLimit`]; requests must satisfy every limit and failed later limits
    /// refund earlier buckets automatically.
    #[must_use]
    pub fn and(mut self, limit: RateLimit) -> Self {
        self.limits.push(limit);
        self.limits.sort_by_key(|l| l.span());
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

    /// Computes a per-request partition key (e.g. tenant, API key, or authenticated user ID).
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

    /// Replaces the backing [`RateLimitStore`] (defaults to a process-wide in-memory store).
    #[must_use]
    pub fn with_store(mut self, store: Arc<dyn RateLimitStore>) -> Self {
        self.store = store;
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

    fn build_partition_key(&self, request: &Request) -> String {
        let mut key = String::from("vael_throttle");
        match &self.bucket {
            Some(bucket) => {
                let _ = write!(key, "|bucket:{bucket:?}");
            }
            None => {
                for limit in &self.limits {
                    let _ = write!(key, ":{}/{}", limit.max(), limit.span().as_millis());
                }
            }
        }
        match &self.key {
            ThrottleKey::Global => key.push_str("|global"),
            ThrottleKey::Custom(custom) => {
                let _ = write!(key, "|by:{custom:?}");
            }
            ThrottleKey::Extractor(f) => {
                let custom = f(request);
                let _ = write!(key, "|fn:{custom}");
            }
            ThrottleKey::ClientIp => {
                let _ = write!(key, "|ip:{}", request.ip());
            }
        }
        key
    }
}

impl Middleware for VaelThrottle {
    async fn handle(&self, request: Request, next: Next) -> laravel::Result<Response> {
        let partition = self.build_partition_key(&request);
        let check_keys: Vec<(String, RateLimit)> = self
            .limits
            .iter()
            .map(|&limit| {
                (
                    format!("{partition}|per:{}", limit.span().as_millis()),
                    limit,
                )
            })
            .collect();
        let check_refs: Vec<(&str, RateLimit)> =
            check_keys.iter().map(|(k, l)| (k.as_str(), *l)).collect();

        let limiter = GcraRateLimiter::new(Arc::clone(&self.store))
            .with_sleeper(Arc::new(TokioRateLimitSleeper));
        let decision = limiter
            .attempt_all(&check_refs)
            .await
            .map_err(|err| laravel::Error::msg(err.to_string()))?;

        match decision {
            Ok(quota) => {
                let mut response = next.run(request).await;
                apply_quota_headers(&mut response, quota);
                Ok(response)
            }
            Err(too_many) => {
                if let Some(hook) = &self.on_denied {
                    hook();
                }
                Ok(too_many_response(too_many))
            }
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

fn too_many_response(too_many: TooManyAttempts) -> Response {
    let seconds = u64::try_from(too_many.retry_after().as_millis().div_ceil(1_000))
        .unwrap_or(u64::MAX)
        .max(1);
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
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
