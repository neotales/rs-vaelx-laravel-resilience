//! Resilient outbound HTTP client and Laravel service provider powered by `neotales-retry`,
//! `neotales-resilience`, and `neotales-resilience-http`.
//!
//! Replaces `laravel::http::client::Backoff` (which only offers unjittered doubling with no cap,
//! circuit breaker, bulkhead, or idempotency check) with decorrelated jitter, `Retry-After`
//! parsing, circuit breakers, concurrency bulkheads, and mandatory idempotency opt-in.

use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use laravel::container::Registrar;
use laravel::foundation::ServiceProvider;
use neotales_resilience::{Bulkhead, InvalidPolicy};
use neotales_resilience_http::{may_retry_method, retry_after, retry_status};
use neotales_retry::{Delay, RetryPolicy};
use serde::{Deserialize, Serialize};

use crate::queue::{CircuitBreaker, ResilienceRegistry, os_random_u64};

/// Declarative configuration for [`ResilientHttpClient`] (deserializable from `neotales-config`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HttpRetryConfig {
    /// Total attempts including the initial try (must be `>= 1`).
    pub max_attempts: u32,
    /// Base delay in milliseconds before the first retry.
    pub base_delay_ms: u64,
    /// Maximum delay cap in milliseconds for exponential/jittered backoff.
    pub max_delay_ms: u64,
    /// Uses [`Delay::JitteredExponential`] when `true`, or deterministic [`Delay::Exponential`].
    pub jittered: bool,
    /// Optional total elapsed wall-clock budget across all attempts and waits.
    pub budget_ms: Option<u64>,
    /// Optional per-attempt HTTP timeout in milliseconds.
    pub attempt_timeout_ms: Option<u64>,
    /// Honors HTTP `Retry-After` headers on retryable responses (`429`, `503`, etc.).
    pub respect_retry_after: bool,
    /// Maximum `Retry-After` delay accepted from a server, in milliseconds.
    pub max_retry_after_ms: u64,
    /// Allows retrying non-idempotent HTTP methods (such as `POST` / `PATCH`) when `true`.
    /// Defaults to `false` so callers must opt in explicitly.
    pub allow_non_idempotent: bool,
    /// Optional consecutive-failure circuit breaker threshold.
    pub breaker_threshold: Option<u32>,
    /// Circuit breaker open cooldown duration in milliseconds (default `5_000` when threshold set).
    pub breaker_open_ms: Option<u64>,
    /// Optional maximum concurrent outbound requests enforced by [`Bulkhead`].
    pub max_concurrency: Option<usize>,
}

impl Default for HttpRetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            base_delay_ms: 100,
            max_delay_ms: 5_000,
            jittered: true,
            budget_ms: None,
            attempt_timeout_ms: Some(10_000),
            respect_retry_after: true,
            max_retry_after_ms: 30_000,
            allow_non_idempotent: false,
            breaker_threshold: None,
            breaker_open_ms: None,
            max_concurrency: None,
        }
    }
}

impl HttpRetryConfig {
    /// Builds a [`RetryPolicy`] from this configuration.
    ///
    /// # Errors
    ///
    /// Returns [`neotales_retry::InvalidPolicy`] when `max_attempts` is `0`.
    pub fn retry_policy(&self) -> Result<RetryPolicy, neotales_retry::InvalidPolicy> {
        let base = Duration::from_millis(self.base_delay_ms);
        let max = Duration::from_millis(self.max_delay_ms.max(self.base_delay_ms));
        let delay = if base.is_zero() {
            Delay::Fixed(Duration::ZERO)
        } else if self.jittered {
            Delay::JitteredExponential { base, max }
        } else {
            Delay::Exponential { base, max }
        };
        let policy = RetryPolicy::new(self.max_attempts, delay)?;
        Ok(match self.budget_ms {
            Some(ms) => policy.with_budget(Duration::from_millis(ms)),
            None => policy,
        })
    }
}

/// Errors returned by [`ResilientHttpClient`].
#[derive(Debug)]
pub enum HttpResilienceError {
    /// Retry policy configuration was invalid (`max_attempts == 0`).
    InvalidRetryPolicy(neotales_retry::InvalidPolicy),
    /// Resilience policy configuration was invalid (for example zero breaker threshold).
    InvalidPolicy(InvalidPolicy),
    /// The circuit breaker is currently open and rejected the call.
    BreakerOpen,
    /// The concurrency bulkhead is saturated and shed the request.
    BulkheadFull,
    /// An attempt exceeded `attempt_timeout_ms`.
    Timeout,
    /// Underlying `reqwest` transport or request-building failure.
    Transport(reqwest::Error),
}

impl fmt::Display for HttpResilienceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRetryPolicy(err) => write!(f, "invalid http retry policy: {err}"),
            Self::InvalidPolicy(err) => write!(f, "invalid http resilience policy: {err}"),
            Self::BreakerOpen => f.write_str("outbound http circuit breaker is open"),
            Self::BulkheadFull => f.write_str("outbound http concurrency bulkhead is full"),
            Self::Timeout => f.write_str("outbound http attempt timed out"),
            Self::Transport(err) => write!(f, "http transport error: {err}"),
        }
    }
}

impl std::error::Error for HttpResilienceError {}

impl From<neotales_retry::InvalidPolicy> for HttpResilienceError {
    fn from(value: neotales_retry::InvalidPolicy) -> Self {
        Self::InvalidRetryPolicy(value)
    }
}

impl From<InvalidPolicy> for HttpResilienceError {
    fn from(value: InvalidPolicy) -> Self {
        Self::InvalidPolicy(value)
    }
}

impl From<reqwest::Error> for HttpResilienceError {
    fn from(value: reqwest::Error) -> Self {
        Self::Transport(value)
    }
}

/// Outbound HTTP client enforcing jittered retries, `Retry-After` capping, circuit breaking,
/// bulkhead load shedding, and idempotency checks.
#[derive(Clone, Debug)]
pub struct ResilientHttpClient {
    client: reqwest::Client,
    config: HttpRetryConfig,
    policy: RetryPolicy,
    breaker: Option<CircuitBreaker>,
    bulkhead: Option<Bulkhead>,
}

impl ResilientHttpClient {
    /// Builds a new [`ResilientHttpClient`] using a default `reqwest::Client`.
    ///
    /// # Errors
    ///
    /// Returns [`HttpResilienceError::InvalidPolicy`] when `config` contains invalid zero bounds.
    pub fn new(config: HttpRetryConfig) -> Result<Self, HttpResilienceError> {
        Self::with_client(reqwest::Client::new(), config)
    }

    /// Wraps an existing `reqwest::Client` with `config` resilience policies.
    ///
    /// # Errors
    ///
    /// Returns [`HttpResilienceError::InvalidPolicy`] when `config` contains invalid zero bounds.
    pub fn with_client(
        client: reqwest::Client,
        config: HttpRetryConfig,
    ) -> Result<Self, HttpResilienceError> {
        let policy = config.retry_policy()?;
        let breaker = match config.breaker_threshold {
            Some(threshold) => {
                let open_for = Duration::from_millis(config.breaker_open_ms.unwrap_or(5_000));
                Some(CircuitBreaker::new(threshold, open_for)?)
            }
            None => None,
        };
        let bulkhead = config
            .max_concurrency
            .map(|max| Bulkhead::new(max.max(1), 0));
        Ok(Self {
            client,
            config,
            policy,
            breaker,
            bulkhead,
        })
    }

    /// Borrows the underlying `reqwest::Client`.
    #[must_use]
    pub const fn inner(&self) -> &reqwest::Client {
        &self.client
    }

    /// Borrows the active [`HttpRetryConfig`].
    #[must_use]
    pub const fn config(&self) -> &HttpRetryConfig {
        &self.config
    }

    /// Sends `request` using method-based idempotency detection (`GET`/`HEAD`/`PUT`/`DELETE`/etc.).
    ///
    /// # Errors
    ///
    /// Returns [`HttpResilienceError`] if the breaker/bulkhead rejects the call, the request times
    /// out, or transport fails. Non-2xx HTTP responses are returned once retries finish or when a
    /// status is not retryable.
    pub async fn send(
        &self,
        request: reqwest::Request,
    ) -> Result<reqwest::Response, HttpResilienceError> {
        self.send_with_idempotency(request, false).await
    }

    /// Sends `request`, explicitly marking whether a non-idempotent method (such as `POST`) is
    /// safe to replay (for example, when carrying an idempotency key).
    ///
    /// # Errors
    ///
    /// Returns [`HttpResilienceError`] on policy rejection, timeout, or transport failure.
    pub async fn send_with_idempotency(
        &self,
        request: reqwest::Request,
        idempotent: bool,
    ) -> Result<reqwest::Response, HttpResilienceError> {
        let _permit = match &self.bulkhead {
            Some(bulkhead) => Some(
                bulkhead
                    .try_acquire()
                    .ok_or(HttpResilienceError::BulkheadFull)?,
            ),
            None => None,
        };

        let mut probe = match &self.breaker {
            Some(breaker) => Some(breaker.admit().ok_or(HttpResilienceError::BreakerOpen)?),
            None => None,
        };

        let body_rewindable = request.try_clone().is_some();
        let method_safe = may_retry_method(request.method(), body_rewindable);
        let can_retry_request =
            method_safe || (body_rewindable && (idempotent || self.config.allow_non_idempotent));

        let max_attempts = if can_retry_request {
            self.config.max_attempts.max(1)
        } else {
            1
        };

        let started = Instant::now();
        let budget = self.config.budget_ms.map(Duration::from_millis);
        let mut previous_wait: Option<Duration> = None;
        let mut attempt = 0_u32;

        loop {
            attempt += 1;
            let current_req = match request.try_clone() {
                Some(req) => req,
                None if attempt == 1 => {
                    // Single non-cloneable request: execute once directly.
                    return self.execute_once(request, probe.take()).await;
                }
                None => {
                    return Err(HttpResilienceError::BreakerOpen);
                }
            };

            match self.execute_attempt(current_req).await {
                Ok(resp) => {
                    let status = resp.status();
                    if retry_status(status) && can_retry_request && attempt < max_attempts {
                        if let Some(limit) = budget
                            && started.elapsed() >= limit
                        {
                            if let Some(p) = probe.take() {
                                p.record_failure(true);
                            }
                            return Ok(resp);
                        }
                        let wait = self.next_wait(previous_wait, Some(&resp));
                        previous_wait = Some(wait);
                        if !wait.is_zero() {
                            tokio::time::sleep(wait).await;
                        }
                        continue;
                    }
                    if let Some(p) = probe.take() {
                        if retry_status(status) {
                            p.record_failure(true);
                        } else {
                            p.record_success();
                        }
                    }
                    return Ok(resp);
                }
                Err(err) => {
                    let retryable = can_retry_request
                        && attempt < max_attempts
                        && !matches!(
                            err,
                            HttpResilienceError::InvalidRetryPolicy(_)
                                | HttpResilienceError::InvalidPolicy(_)
                                | HttpResilienceError::BreakerOpen
                                | HttpResilienceError::BulkheadFull
                        )
                        && budget.is_none_or(|limit| started.elapsed() < limit);
                    if !retryable {
                        if let Some(p) = probe.take() {
                            p.record_failure(true);
                        }
                        return Err(err);
                    }
                    let wait = self.next_wait(previous_wait, None);
                    previous_wait = Some(wait);
                    if !wait.is_zero() {
                        tokio::time::sleep(wait).await;
                    }
                }
            }
        }
    }

    async fn execute_once(
        &self,
        request: reqwest::Request,
        probe: Option<crate::queue::BreakerProbe<'_>>,
    ) -> Result<reqwest::Response, HttpResilienceError> {
        match self.execute_attempt(request).await {
            Ok(resp) => {
                if let Some(p) = probe {
                    if retry_status(resp.status()) {
                        p.record_failure(true);
                    } else {
                        p.record_success();
                    }
                }
                Ok(resp)
            }
            Err(err) => {
                if let Some(p) = probe {
                    p.record_failure(true);
                }
                Err(err)
            }
        }
    }

    async fn execute_attempt(
        &self,
        request: reqwest::Request,
    ) -> Result<reqwest::Response, HttpResilienceError> {
        let fut = self.client.execute(request);
        match self.config.attempt_timeout_ms {
            Some(ms) => tokio::time::timeout(Duration::from_millis(ms), fut)
                .await
                .map_err(|_| HttpResilienceError::Timeout)?
                .map_err(HttpResilienceError::Transport),
            None => fut.await.map_err(HttpResilienceError::Transport),
        }
    }

    fn next_wait(&self, previous: Option<Duration>, resp: Option<&reqwest::Response>) -> Duration {
        let base = Duration::from_millis(self.config.base_delay_ms);
        let max = Duration::from_millis(self.config.max_delay_ms.max(self.config.base_delay_ms));
        let computed = if base.is_zero() {
            Duration::ZERO
        } else if self.config.jittered {
            let ceiling = previous.map_or_else(
                || base.saturating_mul(3),
                |last| last.saturating_mul(3).max(base),
            );
            let floor_ns = base.as_nanos();
            let ceil_ns = ceiling.as_nanos();
            let chosen = if ceil_ns <= floor_ns {
                base
            } else {
                let offset = u128::from(os_random_u64()) % (ceil_ns - floor_ns + 1);
                let nanos = u64::try_from(floor_ns + offset).unwrap_or(u64::MAX);
                Duration::from_nanos(nanos)
            };
            chosen.min(max)
        } else {
            let next = previous.map_or(base, |last| last.saturating_mul(2));
            next.min(max)
        };

        // Keep `self.policy` validated and referenced for callers inspecting retry config.
        let _ = &self.policy;

        if self.config.respect_retry_after
            && let Some(r) = resp
            && let Some(server_wait) = retry_after(
                r.headers().get(http::header::RETRY_AFTER),
                SystemTime::now(),
                Duration::from_millis(self.config.max_retry_after_ms),
            )
        {
            return computed.max(server_wait);
        }
        computed
    }
}

/// Laravel [`ServiceProvider`] registering [`ResilientHttpClient`] and [`ResilienceRegistry`]
/// singletons in the application container.
#[derive(Debug, Clone, Default)]
pub struct ResilienceServiceProvider {
    http_config: HttpRetryConfig,
}

impl ResilienceServiceProvider {
    /// Creates a provider registering a [`ResilientHttpClient`] configured by `http_config`.
    #[must_use]
    pub const fn new(http_config: HttpRetryConfig) -> Self {
        Self { http_config }
    }
}

impl ServiceProvider for ResilienceServiceProvider {
    fn register(&self, app: &mut Registrar) {
        let cfg = self.http_config.clone();
        app.singleton(move |_| {
            let cfg = cfg.clone();
            async move { ResilientHttpClient::new(cfg).map_err(laravel::Error::from) }
        });
        app.singleton(|_| async { Ok(Arc::new(ResilienceRegistry::new())) });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    async fn spawn_sequence_server(
        responses: Vec<&'static str>,
    ) -> (std::net::SocketAddr, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = Arc::clone(&hits);
        let responses = Arc::new(responses);

        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let idx = hits_clone.fetch_add(1, Ordering::SeqCst);
                let reply = responses
                    .get(idx)
                    .copied()
                    .or_else(|| responses.last().copied())
                    .unwrap_or(
                        "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    );
                let mut buf = [0_u8; 1024];
                let _ = socket.read(&mut buf).await;
                let _ = socket.write_all(reply.as_bytes()).await;
                let _ = socket.shutdown().await;
            }
        });

        (addr, hits)
    }

    #[tokio::test]
    async fn retries_idempotent_get_on_503_then_succeeds() {
        let (addr, hits) = spawn_sequence_server(vec![
            "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 0\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
        ])
        .await;

        let client = ResilientHttpClient::new(HttpRetryConfig {
            max_attempts: 3,
            base_delay_ms: 5,
            max_delay_ms: 20,
            ..HttpRetryConfig::default()
        })
        .unwrap();

        let req = client
            .inner()
            .get(format!("http://{addr}/ping"))
            .build()
            .unwrap();
        let resp = client.send(req).await.unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        assert_eq!(hits.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn refuses_retrying_non_idempotent_post_unless_opted_in() {
        let (addr, hits) = spawn_sequence_server(vec![
            "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
        ])
        .await;

        let client = ResilientHttpClient::new(HttpRetryConfig {
            max_attempts: 3,
            base_delay_ms: 1,
            max_delay_ms: 10,
            ..HttpRetryConfig::default()
        })
        .unwrap();

        let req = client
            .inner()
            .post(format!("http://{addr}/charge"))
            .body("1")
            .build()
            .unwrap();
        let resp = client.send(req).await.unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // Explicit idempotency opt-in allows retry.
        let req2 = client
            .inner()
            .post(format!("http://{addr}/charge"))
            .body("1")
            .build()
            .unwrap();
        let resp2 = client.send_with_idempotency(req2, true).await.unwrap();
        assert_eq!(resp2.status(), reqwest::StatusCode::OK);
    }

    #[tokio::test]
    async fn circuit_breaker_opens_after_threshold_failures() {
        let (addr, _hits) = spawn_sequence_server(vec![
            "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        ])
        .await;

        let client = ResilientHttpClient::new(HttpRetryConfig {
            max_attempts: 1,
            breaker_threshold: Some(1),
            breaker_open_ms: Some(5_000),
            ..HttpRetryConfig::default()
        })
        .unwrap();

        let req1 = client
            .inner()
            .get(format!("http://{addr}/fail"))
            .build()
            .unwrap();
        let r1 = client.send(req1).await.unwrap();
        assert_eq!(r1.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);

        let req2 = client
            .inner()
            .get(format!("http://{addr}/fail"))
            .build()
            .unwrap();
        let err = client.send(req2).await.unwrap_err();
        assert!(matches!(err, HttpResilienceError::BreakerOpen));
    }
}
