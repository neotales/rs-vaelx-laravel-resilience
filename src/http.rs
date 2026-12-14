//! Resilient outbound HTTP client and Laravel service provider powered by `neotales-retry`,
//! `neotales-resilience`, and `neotales-resilience-http`.
//!
//! Replaces `laravel::http::client::Backoff` (which only offers unjittered doubling with no cap,
//! circuit breaker, bulkhead, or idempotency check) with decorrelated jitter, `Retry-After`
//! parsing, circuit breakers, concurrency bulkheads, and mandatory idempotency opt-in.

use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use laravel::container::Registrar;
use laravel::foundation::ServiceProvider;
use neotales_resilience::{BreakerPermit, Bulkhead, CircuitBreaker, InvalidPolicy};
use neotales_resilience_http::{may_retry_method, retry_after, retry_status};
use neotales_retry::{Delay, DelaySequence, RetryPolicy, RetryPolicyError};
use serde::{Deserialize, Serialize};

use crate::queue::{ResilienceRegistry, os_random_u64};

#[allow(deprecated)] // Matches laravel-rust's ring provider choice to avoid aws-lc-rs C builds.
fn ensure_rustls_provider() {
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        let _ = rustls::crypto::ring::default_provider().install_default();
    }
}

fn scrub_reqwest_error(err: reqwest::Error) -> HttpResilienceError {
    HttpResilienceError::Transport(err.without_url())
}

fn is_local_or_policy_error(err: &HttpResilienceError) -> bool {
    match err {
        HttpResilienceError::InvalidRetryPolicy(_)
        | HttpResilienceError::InvalidPolicy(_)
        | HttpResilienceError::BreakerOpen
        | HttpResilienceError::BulkheadFull => true,
        HttpResilienceError::Transport(inner) => inner.is_builder() || inner.is_redirect(),
        HttpResilienceError::Timeout => false,
    }
}

fn budget_fits(deadline: Option<tokio::time::Instant>, wait: Duration) -> bool {
    deadline.is_none_or(|dl| {
        tokio::time::Instant::now()
            .checked_add(wait)
            .is_some_and(|wake| wake < dl)
    })
}

fn budget_expired(deadline: Option<tokio::time::Instant>) -> bool {
    deadline.is_some_and(|dl| tokio::time::Instant::now() >= dl)
}

async fn sleep_within_budget(deadline: Option<tokio::time::Instant>, wait: Duration) -> bool {
    if !wait.is_zero() {
        tokio::time::sleep(wait).await;
    }
    !budget_expired(deadline)
}

/// Declarative configuration for [`ResilientHttpClient`] (deserializable from `neotales-config`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HttpRetryConfig {
    /// Total attempts including the initial try (must be `>= 1`).
    pub max_attempts: u32,
    /// Base delay in milliseconds before the first retry.
    pub base_delay_ms: u64,
    /// Maximum delay cap in milliseconds for exponential and jittered backoff.
    pub max_delay_ms: u64,
    /// Uses [`Delay::JitteredExponential`] when `true`, or deterministic [`Delay::Exponential`].
    pub jittered: bool,
    /// Optional total elapsed wall-clock budget across all attempts and waits (through response
    /// headers).
    pub budget_ms: Option<u64>,
    /// Optional per-attempt HTTP timeout in milliseconds (capped by remaining budget).
    pub attempt_timeout_ms: Option<u64>,
    /// Honors HTTP `Retry-After` headers on retryable responses (`429`, `503`, etc.).
    pub respect_retry_after: bool,
    /// Maximum `Retry-After` delay accepted from a server, in milliseconds.
    pub max_retry_after_ms: u64,
    /// Allows retrying non-idempotent HTTP methods (such as `POST` and `PATCH`) when `true`.
    /// Defaults to `false` so callers must opt in explicitly.
    pub allow_non_idempotent: bool,
    /// Optional consecutive-failure circuit breaker threshold.
    pub breaker_threshold: Option<u32>,
    /// Circuit breaker open cooldown duration in milliseconds (default `5_000` when threshold set).
    pub breaker_open_ms: Option<u64>,
    /// Optional maximum concurrent outbound requests enforced by [`Bulkhead`].
    pub max_concurrency: Option<usize>,
    /// Optional redirect limit for owned clients built by [`ResilientHttpClient::new`] or
    /// [`ResilientHttpClient::with_builder`]. Set `Some(0)` to disable following redirects.
    pub redirect_limit: Option<usize>,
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
            redirect_limit: None,
        }
    }
}

impl HttpRetryConfig {
    /// Builds a [`RetryPolicy`] from this configuration.
    ///
    /// # Errors
    ///
    /// Returns [`RetryPolicyError`] when `max_attempts` is `0` or `max_delay_ms < base_delay_ms`
    /// with a non-zero `base_delay_ms`.
    pub fn retry_policy(&self) -> Result<RetryPolicy, RetryPolicyError> {
        let base = Duration::from_millis(self.base_delay_ms);
        let max = Duration::from_millis(self.max_delay_ms);
        let delay = if base.is_zero() {
            Delay::fixed(Duration::ZERO)
        } else if self.jittered {
            Delay::decorrelated_jitter(base, max)
        } else {
            Delay::exponential(base, max)
        };
        let policy = RetryPolicy::new(self.max_attempts, delay)?;
        Ok(match self.budget_ms {
            Some(ms) => policy.with_budget(Duration::from_millis(ms)),
            None => policy,
        })
    }
}

/// Errors returned by [`ResilientHttpClient`].
pub enum HttpResilienceError {
    /// Retry policy configuration was invalid (`max_attempts == 0` or `max < base`).
    InvalidRetryPolicy(RetryPolicyError),
    /// Resilience policy configuration was invalid (for example zero breaker threshold or zero
    /// concurrency).
    InvalidPolicy(InvalidPolicy),
    /// The circuit breaker is currently open and rejected the call.
    BreakerOpen,
    /// The concurrency bulkhead is saturated and shed the request.
    BulkheadFull,
    /// An attempt or the overall wall-clock budget timed out.
    Timeout,
    /// Underlying `reqwest` transport or request-building failure (with URL stripped).
    Transport(reqwest::Error),
}

impl fmt::Debug for HttpResilienceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRetryPolicy(err) => {
                f.debug_tuple("InvalidRetryPolicy").field(err).finish()
            }
            Self::InvalidPolicy(err) => f.debug_tuple("InvalidPolicy").field(err).finish(),
            Self::BreakerOpen => f.write_str("BreakerOpen"),
            Self::BulkheadFull => f.write_str("BulkheadFull"),
            Self::Timeout => f.write_str("Timeout"),
            // Format scrubbed Display and predicate flags rather than delegating to reqwest::Error's
            // Debug, which can print nested source URLs (such as https_only redirect rejections).
            Self::Transport(err) => f
                .debug_struct("Transport")
                .field("message", &err.to_string())
                .field("is_builder", &err.is_builder())
                .field("is_redirect", &err.is_redirect())
                .field("is_timeout", &err.is_timeout())
                .field("is_connect", &err.is_connect())
                .field("status", &err.status())
                .finish(),
        }
    }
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

impl std::error::Error for HttpResilienceError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidRetryPolicy(err) => Some(err),
            Self::InvalidPolicy(err) => Some(err),
            Self::Transport(err) => {
                // Skip any nested reqwest::Error layers (for example https_only redirect
                // rejections) because reqwest::Error::without_url only scrubs the outer layer.
                let mut source = std::error::Error::source(err);
                while let Some(inner) = source {
                    if inner.is::<reqwest::Error>() {
                        source = inner.source();
                    } else {
                        return Some(inner);
                    }
                }
                None
            }
            Self::BreakerOpen | Self::BulkheadFull | Self::Timeout => None,
        }
    }
}

impl From<RetryPolicyError> for HttpResilienceError {
    fn from(value: RetryPolicyError) -> Self {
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
        scrub_reqwest_error(value)
    }
}

/// Outbound HTTP client enforcing jittered retries, `Retry-After` capping, circuit breaking,
/// bulkhead load shedding, monotonic call budgets, and idempotency checks.
#[derive(Clone)]
pub struct ResilientHttpClient {
    client: reqwest::Client,
    config: HttpRetryConfig,
    policy: RetryPolicy,
    breaker: Option<CircuitBreaker>,
    bulkhead: Option<Bulkhead>,
}

impl fmt::Debug for ResilientHttpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResilientHttpClient")
            .field("config", &self.config)
            .field("policy", &self.policy)
            .field("breaker", &self.breaker)
            .field("bulkhead", &self.bulkhead)
            .finish_non_exhaustive()
    }
}

impl ResilientHttpClient {
    /// Builds a new [`ResilientHttpClient`] using an owned `reqwest::Client`.
    ///
    /// Installs the `rustls` `ring` crypto provider if no process-wide provider is configured yet,
    /// disables `reqwest`'s built-in protocol retry layer so [`ResilientHttpClient`] remains the
    /// single retry coordinator, and applies [`HttpRetryConfig::redirect_limit`].
    ///
    /// # Errors
    ///
    /// Returns [`HttpResilienceError`] when `config` has invalid bounds or `reqwest::Client`
    /// construction fails.
    pub fn new(config: HttpRetryConfig) -> Result<Self, HttpResilienceError> {
        Self::with_builder(config, |builder| builder)
    }

    /// Builds a new [`ResilientHttpClient`] by customizing the [`reqwest::ClientBuilder`].
    ///
    /// Installs the `rustls` `ring` crypto provider if needed, sets `reqwest::retry::never()`,
    /// applies [`HttpRetryConfig::redirect_limit`], and then runs `configure`.
    ///
    /// # Errors
    ///
    /// Returns [`HttpResilienceError`] when `config` has invalid bounds or `reqwest::Client`
    /// construction fails.
    pub fn with_builder(
        config: HttpRetryConfig,
        configure: impl FnOnce(reqwest::ClientBuilder) -> reqwest::ClientBuilder,
    ) -> Result<Self, HttpResilienceError> {
        let (policy, breaker, bulkhead) = Self::build_policies(&config)?;
        ensure_rustls_provider();
        let mut builder = reqwest::Client::builder().retry(reqwest::retry::never());
        builder = match config.redirect_limit {
            Some(0) => builder.redirect(reqwest::redirect::Policy::none()),
            Some(limit) => builder.redirect(reqwest::redirect::Policy::limited(limit)),
            None => builder,
        };
        let client = configure(builder).build().map_err(scrub_reqwest_error)?;
        Ok(Self {
            client,
            config,
            policy,
            breaker,
            bulkhead,
        })
    }

    /// Wraps an existing `reqwest::Client` with `config` resilience policies.
    ///
    /// Caller-supplied `reqwest::Client` instances keep their own TLS, redirect, and
    /// `reqwest::retry` settings (prefer `.retry(reqwest::retry::never())` when constructing the
    /// inner client to avoid nested protocol retries).
    ///
    /// # Errors
    ///
    /// Returns [`HttpResilienceError`] when `config` contains invalid bounds such as
    /// `max_attempts == 0`, `max_delay_ms < base_delay_ms`, `breaker_threshold == Some(0)`, or
    /// `max_concurrency == Some(0)`.
    pub fn with_client(
        client: reqwest::Client,
        config: HttpRetryConfig,
    ) -> Result<Self, HttpResilienceError> {
        let (policy, breaker, bulkhead) = Self::build_policies(&config)?;
        Ok(Self {
            client,
            config,
            policy,
            breaker,
            bulkhead,
        })
    }

    fn build_policies(
        config: &HttpRetryConfig,
    ) -> Result<(RetryPolicy, Option<CircuitBreaker>, Option<Bulkhead>), HttpResilienceError> {
        let policy = config.retry_policy()?;
        let breaker = match config.breaker_threshold {
            Some(threshold) => {
                let open_for = Duration::from_millis(config.breaker_open_ms.unwrap_or(5_000));
                Some(CircuitBreaker::new(threshold, open_for)?)
            }
            None => None,
        };
        let bulkhead = match config.max_concurrency {
            Some(0) => {
                return Err(HttpResilienceError::InvalidPolicy(
                    InvalidPolicy::ZeroThreshold,
                ));
            }
            Some(max) => Some(Bulkhead::new(max, 0)),
            None => None,
        };
        Ok((policy, breaker, bulkhead))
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

    /// Sends `request` using method-based idempotency detection (`GET`, `HEAD`, `PUT`, `DELETE`,
    /// `OPTIONS`, and `TRACE`).
    ///
    /// # Errors
    ///
    /// Returns [`HttpResilienceError`] if the breaker or bulkhead rejects the call, the request or
    /// call budget times out, or transport fails. Non-2xx HTTP responses are returned once retries
    /// finish, when a status is not retryable, or when a retry wait exceeds the remaining budget.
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

        let breaker_permit = match &self.breaker {
            Some(breaker) => Some(
                breaker
                    .try_admit()
                    .map_err(|_| HttpResilienceError::BreakerOpen)?,
            ),
            None => None,
        };

        self.run_retry_loop(request, idempotent, breaker_permit)
            .await
    }

    async fn run_retry_loop(
        &self,
        mut request: reqwest::Request,
        idempotent: bool,
        mut breaker_permit: Option<BreakerPermit>,
    ) -> Result<reqwest::Response, HttpResilienceError> {
        let body_rewindable = request.try_clone().is_some();
        let method_safe = may_retry_method(request.method(), body_rewindable);
        let mut can_retry_request =
            method_safe || (body_rewindable && (idempotent || self.config.allow_non_idempotent));
        let max_attempts = if can_retry_request {
            self.config.max_attempts.max(1)
        } else {
            1
        };

        let deadline = self
            .config
            .budget_ms
            .and_then(|ms| tokio::time::Instant::now().checked_add(Duration::from_millis(ms)));
        let mut delays = self.policy.delays();
        let mut attempt = 0_u32;

        loop {
            attempt += 1;
            let attempt_timeout = match self.effective_attempt_timeout(deadline, attempt) {
                Ok(timeout) => timeout,
                Err(timeout_err) => {
                    Self::settle_failure(breaker_permit.take());
                    return Err(timeout_err);
                }
            };

            let (current_req, next_request) = if attempt < max_attempts && can_retry_request {
                if let Some(cloned) = request.try_clone() {
                    (cloned, Some(request))
                } else {
                    can_retry_request = false;
                    (request, None)
                }
            } else {
                can_retry_request = false;
                (request, None)
            };

            match self.execute_attempt(current_req, attempt_timeout).await {
                Ok(resp) => {
                    let status = resp.status();
                    if retry_status(status)
                        && can_retry_request
                        && let Some(saved_req) = next_request
                    {
                        let wait = self.next_wait(&mut delays, Some(&resp));
                        if !budget_fits(deadline, wait) {
                            Self::settle_failure(breaker_permit.take());
                            return Ok(resp);
                        }
                        // Drop discarded response before sleeping so the upstream connection is
                        // released while backing off.
                        drop(resp);
                        if !sleep_within_budget(deadline, wait).await {
                            Self::settle_failure(breaker_permit.take());
                            return Err(HttpResilienceError::Timeout);
                        }
                        request = saved_req;
                        continue;
                    }
                    if retry_status(status) {
                        Self::settle_failure(breaker_permit.take());
                    } else {
                        Self::settle_success(breaker_permit.take());
                    }
                    return Ok(resp);
                }
                Err(err) => {
                    if is_local_or_policy_error(&err) {
                        Self::settle_ignore(breaker_permit.take());
                        return Err(err);
                    }
                    if !can_retry_request || attempt >= max_attempts {
                        Self::settle_failure(breaker_permit.take());
                        return Err(err);
                    }
                    let Some(saved_req) = next_request else {
                        Self::settle_failure(breaker_permit.take());
                        return Err(err);
                    };
                    let wait = self.next_wait(&mut delays, None);
                    if !budget_fits(deadline, wait) || !sleep_within_budget(deadline, wait).await {
                        Self::settle_failure(breaker_permit.take());
                        return Err(err);
                    }
                    request = saved_req;
                }
            }
        }
    }

    fn effective_attempt_timeout(
        &self,
        deadline: Option<tokio::time::Instant>,
        attempt: u32,
    ) -> Result<Option<Duration>, HttpResilienceError> {
        let configured = self.config.attempt_timeout_ms.map(Duration::from_millis);
        let remaining = match deadline {
            Some(dl) => {
                let now = tokio::time::Instant::now();
                let rem = if attempt == 1 {
                    dl.saturating_duration_since(now)
                } else {
                    let Some(rem) = dl.checked_duration_since(now) else {
                        return Err(HttpResilienceError::Timeout);
                    };
                    if rem.is_zero() {
                        return Err(HttpResilienceError::Timeout);
                    }
                    rem
                };
                Some(rem)
            }
            None => None,
        };
        Ok(match (configured, remaining) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        })
    }

    async fn execute_attempt(
        &self,
        request: reqwest::Request,
        attempt_timeout: Option<Duration>,
    ) -> Result<reqwest::Response, HttpResilienceError> {
        let fut = self.client.execute(request);
        match attempt_timeout {
            Some(limit) => tokio::time::timeout(limit, fut)
                .await
                .map_err(|_| HttpResilienceError::Timeout)?
                .map_err(scrub_reqwest_error),
            None => fut.await.map_err(scrub_reqwest_error),
        }
    }

    fn next_wait(&self, delays: &mut DelaySequence, resp: Option<&reqwest::Response>) -> Duration {
        let computed = delays.next_delay(os_random_u64);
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

    fn settle_success(permit: Option<BreakerPermit>) {
        if let Some(permit) = permit {
            let _ = permit.success();
        }
    }

    fn settle_failure(permit: Option<BreakerPermit>) {
        if let Some(permit) = permit {
            let _ = permit.failure();
        }
    }

    fn settle_ignore(permit: Option<BreakerPermit>) {
        if let Some(permit) = permit {
            permit.ignore();
        }
    }
}

#[derive(Clone, Default)]
enum ProviderClient {
    #[default]
    Default,
    Custom(reqwest::Client),
    Builder(Arc<dyn Fn(reqwest::ClientBuilder) -> reqwest::ClientBuilder + Send + Sync>),
}

/// Laravel [`ServiceProvider`] registering [`ResilientHttpClient`] and `Arc<ResilienceRegistry>`
/// singletons in the application container.
///
/// For `laravel-rust` 0.2 compatibility, [`ResilienceRegistry`] lookup by
/// [`CircuitBreakerMiddleware::named`](crate::CircuitBreakerMiddleware::named) and
/// [`BulkheadMiddleware::named`](crate::BulkheadMiddleware::named) requires registering the
/// populated registry directly via `services.instance(registry)`.
#[derive(Clone, Default)]
pub struct ResilienceServiceProvider {
    http_config: HttpRetryConfig,
    client: ProviderClient,
}

impl fmt::Debug for ResilienceServiceProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mode = match &self.client {
            ProviderClient::Default => "default",
            ProviderClient::Custom(_) => "custom_client",
            ProviderClient::Builder(_) => "custom_builder",
        };
        f.debug_struct("ResilienceServiceProvider")
            .field("http_config", &self.http_config)
            .field("client_mode", &mode)
            .finish_non_exhaustive()
    }
}

impl ResilienceServiceProvider {
    /// Creates a provider registering a [`ResilientHttpClient`] configured by `http_config`.
    #[must_use]
    pub const fn new(http_config: HttpRetryConfig) -> Self {
        Self {
            http_config,
            client: ProviderClient::Default,
        }
    }

    /// Configures the provider to wrap a caller-supplied [`reqwest::Client`].
    ///
    /// Note that `http_config.redirect_limit` is ignored for prebuilt clients (the supplied client
    /// keeps its own redirect, retry, and TLS settings). If you construct `client` before
    /// `Application::configure()` runs, install a `rustls::crypto::CryptoProvider` first (or use
    /// [`Self::with_client_builder`], which installs the `ring` provider inside the singleton
    /// factory).
    #[must_use]
    pub fn with_client(mut self, client: reqwest::Client) -> Self {
        self.client = ProviderClient::Custom(client);
        self
    }

    /// Configures the provider to customize the owned [`reqwest::ClientBuilder`] (such as
    /// redirect policy, root certificates, or timeouts).
    #[must_use]
    pub fn with_client_builder<F>(mut self, configure: F) -> Self
    where
        F: Fn(reqwest::ClientBuilder) -> reqwest::ClientBuilder + Send + Sync + 'static,
    {
        self.client = ProviderClient::Builder(Arc::new(configure));
        self
    }
}

impl ServiceProvider for ResilienceServiceProvider {
    fn register(&self, app: &mut Registrar) {
        let cfg = self.http_config.clone();
        let client_mode = self.client.clone();
        app.singleton(move |_| {
            let cfg = cfg.clone();
            let client_mode = client_mode.clone();
            async move {
                let built = match client_mode {
                    ProviderClient::Default => ResilientHttpClient::new(cfg),
                    ProviderClient::Custom(client) => ResilientHttpClient::with_client(client, cfg),
                    ProviderClient::Builder(configure) => {
                        ResilientHttpClient::with_builder(cfg, |builder| configure(builder))
                    }
                };
                built.map_err(laravel::Error::from)
            }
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

    async fn spawn_delayed_header_server(
        delay: Duration,
    ) -> (std::net::SocketAddr, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = Arc::clone(&hits);

        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                hits_clone.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0_u8; 1024];
                let _ = socket.read(&mut buf).await;
                tokio::time::sleep(delay).await;
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    )
                    .await;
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
        let (addr1, hits1) = spawn_sequence_server(vec![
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
            .post(format!("http://{addr1}/charge"))
            .body("1")
            .build()
            .unwrap();
        let resp = client.send(req).await.unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(hits1.load(Ordering::SeqCst), 1);

        // Explicit idempotency opt-in allows retry on a separate 503 -> 200 sequence.
        let (addr2, hits2) = spawn_sequence_server(vec![
            "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
        ])
        .await;
        let req2 = client
            .inner()
            .post(format!("http://{addr2}/charge"))
            .body("1")
            .build()
            .unwrap();
        let resp2 = client.send_with_idempotency(req2, true).await.unwrap();
        assert_eq!(resp2.status(), reqwest::StatusCode::OK);
        assert_eq!(hits2.load(Ordering::SeqCst), 2);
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

    #[tokio::test]
    async fn rejects_zero_max_concurrency_and_max_below_base() {
        let zero_concurrency = ResilientHttpClient::new(HttpRetryConfig {
            max_concurrency: Some(0),
            ..HttpRetryConfig::default()
        });
        assert!(matches!(
            zero_concurrency,
            Err(HttpResilienceError::InvalidPolicy(
                InvalidPolicy::ZeroThreshold
            ))
        ));

        let max_below_base = ResilientHttpClient::new(HttpRetryConfig {
            base_delay_ms: 100,
            max_delay_ms: 20,
            ..HttpRetryConfig::default()
        });
        assert!(matches!(
            max_below_base,
            Err(HttpResilienceError::InvalidRetryPolicy(
                RetryPolicyError::MaxBelowBase { .. }
            ))
        ));
    }

    #[tokio::test]
    async fn budget_caps_slow_headers_and_refuses_oversized_retry_after() {
        // 1. Slow server response headers cannot outlive budget_ms even when attempt_timeout_ms is huge.
        let (slow_addr, slow_hits) = spawn_delayed_header_server(Duration::from_secs(3)).await;
        let client = ResilientHttpClient::new(HttpRetryConfig {
            max_attempts: 3,
            budget_ms: Some(250),
            attempt_timeout_ms: Some(10_000),
            base_delay_ms: 5,
            max_delay_ms: 20,
            breaker_threshold: Some(1),
            max_concurrency: Some(1),
            ..HttpRetryConfig::default()
        })
        .unwrap();

        let started = std::time::Instant::now();
        let slow_req = client
            .inner()
            .get(format!("http://{slow_addr}/slow"))
            .build()
            .unwrap();
        let err = client.send(slow_req).await.unwrap_err();
        assert!(matches!(err, HttpResilienceError::Timeout));
        assert!(started.elapsed() < Duration::from_millis(2_000));
        assert_eq!(slow_hits.load(Ordering::SeqCst), 1);
        // Bulkhead slot must be released and breaker tripped on timeout.
        assert!(client.bulkhead.as_ref().unwrap().try_acquire().is_some());
        let blocked = client
            .send(
                client
                    .inner()
                    .get(format!("http://{slow_addr}/slow"))
                    .build()
                    .unwrap(),
            )
            .await
            .unwrap_err();
        assert!(matches!(blocked, HttpResilienceError::BreakerOpen));

        // 2. Oversized Retry-After cannot sleep past budget_ms; returns last 503 immediately.
        let (ra_addr, ra_hits) = spawn_sequence_server(vec![
            "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 30\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
        ])
        .await;
        let ra_client = ResilientHttpClient::new(HttpRetryConfig {
            max_attempts: 3,
            budget_ms: Some(250),
            attempt_timeout_ms: Some(10_000),
            base_delay_ms: 5,
            max_delay_ms: 20,
            max_retry_after_ms: 30_000,
            ..HttpRetryConfig::default()
        })
        .unwrap();
        let started_ra = std::time::Instant::now();
        let ra_req = ra_client
            .inner()
            .get(format!("http://{ra_addr}/ra"))
            .build()
            .unwrap();
        let resp = ra_client.send(ra_req).await.unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
        assert!(started_ra.elapsed() < Duration::from_millis(2_000));
        assert_eq!(ra_hits.load(Ordering::SeqCst), 1);

        // 3. Streaming / non-cloneable body is also bounded by budget_ms even when attempt_timeout_ms is None.
        let (stream_addr, stream_hits) = spawn_delayed_header_server(Duration::from_secs(3)).await;
        let stream_client = ResilientHttpClient::new(HttpRetryConfig {
            max_attempts: 3,
            budget_ms: Some(250),
            attempt_timeout_ms: None,
            max_concurrency: Some(1),
            ..HttpRetryConfig::default()
        })
        .unwrap();
        let stream_body = reqwest::Body::wrap("streaming-payload".to_owned());
        let stream_req = stream_client
            .inner()
            .post(format!("http://{stream_addr}/stream"))
            .body(stream_body)
            .build()
            .unwrap();
        assert!(stream_req.try_clone().is_none());
        let started_stream = std::time::Instant::now();
        let stream_err = stream_client
            .send_with_idempotency(stream_req, true)
            .await
            .unwrap_err();
        assert!(matches!(stream_err, HttpResilienceError::Timeout));
        assert!(started_stream.elapsed() < Duration::from_millis(2_000));
        assert_eq!(stream_hits.load(Ordering::SeqCst), 1);
        assert!(
            stream_client
                .bulkhead
                .as_ref()
                .unwrap()
                .try_acquire()
                .is_some()
        );
    }

    #[tokio::test]
    async fn local_builder_and_redirect_errors_strip_secrets_and_do_not_trip_breaker() {
        ensure_rustls_provider();
        let (ok_addr, ok_hits) = spawn_sequence_server(vec![
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
        ])
        .await;

        let mut default_headers = reqwest::header::HeaderMap::new();
        default_headers.insert(
            reqwest::header::HeaderName::from_static("x-api-key"),
            reqwest::header::HeaderValue::from_static("super-secret-header-marker"),
        );
        let custom = reqwest::Client::builder()
            .default_headers(default_headers)
            .redirect(reqwest::redirect::Policy::limited(0))
            .retry(reqwest::retry::never())
            .build()
            .unwrap();

        let client = ResilientHttpClient::with_client(
            custom,
            HttpRetryConfig {
                max_attempts: 3,
                base_delay_ms: 5,
                max_delay_ms: 20,
                breaker_threshold: Some(1),
                ..HttpRetryConfig::default()
            },
        )
        .unwrap();

        // Debug must omit underlying reqwest::Client and its default_headers.
        let client_debug = format!("{client:?}");
        assert!(!client_debug.contains("super-secret-header-marker"));

        // Local bad-scheme error must strip credentials/query and must not retry or open breaker.
        let bad_req = reqwest::Request::new(
            reqwest::Method::GET,
            reqwest::Url::parse("ftp://user:pass-secret@example.test/path?token=query-secret")
                .unwrap(),
        );
        let err = client.send(bad_req).await.unwrap_err();
        let err_display = format!("{err}");
        let err_debug = format!("{err:?}");
        assert!(!err_display.contains("pass-secret"));
        assert!(!err_display.contains("query-secret"));
        assert!(!err_debug.contains("pass-secret"));
        assert!(!err_debug.contains("query-secret"));
        assert_eq!(
            client.breaker.as_ref().unwrap().state(),
            neotales_resilience::BreakerState::Closed
        );

        // Redirect policy failure must strip URL and must not trip breaker either.
        let (redir_addr, redir_hits) = spawn_sequence_server(vec![
            "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1/secret?api_key=redir-secret\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        ])
        .await;
        let redir_req = client
            .inner()
            .get(format!("http://{redir_addr}/start?token=start-secret"))
            .build()
            .unwrap();
        let redir_err = client.send(redir_req).await.unwrap_err();
        let redir_disp = format!("{redir_err}");
        let redir_dbg = format!("{redir_err:?}");
        assert!(!redir_disp.contains("start-secret"));
        assert!(!redir_disp.contains("redir-secret"));
        assert!(!redir_dbg.contains("start-secret"));
        assert!(!redir_dbg.contains("redir-secret"));
        assert_eq!(redir_hits.load(Ordering::SeqCst), 1);
        assert_eq!(
            client.breaker.as_ref().unwrap().state(),
            neotales_resilience::BreakerState::Closed
        );

        // One-shot non-idempotent POST local builder error must also leave breaker Closed.
        let one_shot_bad = reqwest::Request::new(
            reqwest::Method::POST,
            reqwest::Url::parse("ftp://user:one-shot-secret@example.test/post").unwrap(),
        );
        let one_shot_err = client.send(one_shot_bad).await.unwrap_err();
        assert!(!format!("{one_shot_err:?}").contains("one-shot-secret"));
        assert_eq!(
            client.breaker.as_ref().unwrap().state(),
            neotales_resilience::BreakerState::Closed
        );

        // Subsequent healthy request succeeds because local/redirect errors did not trip threshold 1.
        let ok_req = client
            .inner()
            .get(format!("http://{ok_addr}/ok"))
            .build()
            .unwrap();
        let resp = client.send(ok_req).await.unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        assert_eq!(ok_hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn https_only_and_nested_redirect_errors_never_leak_urls_across_source_or_laravel_error()
    {
        ensure_rustls_provider();
        let https_only_client = ResilientHttpClient::with_builder(
            HttpRetryConfig {
                max_attempts: 1,
                breaker_threshold: Some(1),
                ..HttpRetryConfig::default()
            },
            |b| b.https_only(true),
        )
        .unwrap();
        let https_req = reqwest::Request::new(
            reqwest::Method::GET,
            reqwest::Url::parse("http://user:nested-pass@127.0.0.1/cb?secret=nested-query")
                .unwrap(),
        );
        let https_err = https_only_client.send(https_req).await.unwrap_err();
        assert!(std::error::Error::source(&https_err).is_some());
        assert!(!format!("{https_err}").contains("nested-pass"));
        assert!(!format!("{https_err}").contains("nested-query"));
        assert!(!format!("{https_err:?}").contains("nested-pass"));
        assert!(!format!("{https_err:?}").contains("nested-query"));
        assert_eq!(
            https_only_client.breaker.as_ref().unwrap().state(),
            neotales_resilience::BreakerState::Closed
        );

        // Build a 2-level nested reqwest::Error (outer Redirect wrapping an inner reqwest::Error
        // carrying URL credentials and query secrets) and verify Error::source() + laravel::Error
        // formatting never expose the inner URL.
        let inner_raw_err = https_only_client
            .inner()
            .execute(reqwest::Request::new(
                reqwest::Method::GET,
                reqwest::Url::parse(
                    "http://nested-user:nested-secret@127.0.0.1/cb?token=nested-token",
                )
                .unwrap(),
            ))
            .await
            .unwrap_err();
        let nested_slot = std::sync::Mutex::new(Some(inner_raw_err));
        let (redir_addr, _) = spawn_sequence_server(vec![
            "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1/next?api_key=redir-token\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        ])
        .await;
        let nested_client = ResilientHttpClient::with_builder(
            HttpRetryConfig {
                max_attempts: 1,
                breaker_threshold: Some(1),
                ..HttpRetryConfig::default()
            },
            move |b| {
                b.redirect(reqwest::redirect::Policy::custom(move |attempt| {
                    if let Some(err) = nested_slot.lock().unwrap().take() {
                        attempt.error(err)
                    } else {
                        attempt.stop()
                    }
                }))
            },
        )
        .unwrap();

        let req = nested_client
            .inner()
            .get(format!("http://{redir_addr}/start?token=outer-token"))
            .build()
            .unwrap();
        let err = nested_client.send(req).await.unwrap_err();
        let err_display = format!("{err}");
        let err_debug = format!("{err:?}");
        let mut chain_text = String::new();
        let mut cursor: Option<&(dyn std::error::Error + 'static)> =
            std::error::Error::source(&err);
        while let Some(cause) = cursor {
            use std::fmt::Write as _;
            let _ = write!(chain_text, "|{cause}|{cause:?}");
            cursor = cause.source();
        }
        let laravel_err = laravel::Error::from(err);
        let laravel_alt = format!("{laravel_err:#}");
        let laravel_dbg = format!("{laravel_err:?}");

        for rendered in [
            &err_display,
            &err_debug,
            &chain_text,
            &laravel_alt,
            &laravel_dbg,
        ] {
            assert!(!rendered.contains("nested-secret"), "leaked in: {rendered}");
            assert!(!rendered.contains("nested-token"), "leaked in: {rendered}");
            assert!(!rendered.contains("outer-token"), "leaked in: {rendered}");
            assert!(!rendered.contains("redir-token"), "leaked in: {rendered}");
        }
        assert_eq!(
            nested_client.breaker.as_ref().unwrap().state(),
            neotales_resilience::BreakerState::Closed
        );
    }

    #[tokio::test]
    async fn discarded_retry_response_is_dropped_before_sleeping() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let dropped_before_sleep = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = Arc::clone(&dropped_before_sleep);

        tokio::spawn(async move {
            // Attempt 1: send 503 headers with an unfinished body, then verify the client closes
            // the connection before the 500ms backoff elapses.
            let (mut sock1, _) = listener.accept().await.unwrap();
            let mut req_buf = [0_u8; 512];
            let _ = sock1.read(&mut req_buf).await;
            sock1
                .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4096\r\n\r\npart")
                .await
                .unwrap();
            let started = std::time::Instant::now();
            let mut eof_buf = [0_u8; 16];
            let eof_read =
                tokio::time::timeout(Duration::from_millis(350), sock1.read(&mut eof_buf)).await;
            if matches!(eof_read, Ok(Ok(0) | Err(_)))
                && started.elapsed() < Duration::from_millis(350)
            {
                flag.store(true, Ordering::SeqCst);
            }
            drop(sock1);

            // Attempt 2: return 200 OK.
            let (mut sock2, _) = listener.accept().await.unwrap();
            let _ = sock2.read(&mut req_buf).await;
            sock2
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await
                .unwrap();
            let _ = sock2.shutdown().await;
        });

        let client = ResilientHttpClient::new(HttpRetryConfig {
            max_attempts: 2,
            base_delay_ms: 500,
            max_delay_ms: 500,
            jittered: false,
            redirect_limit: Some(0),
            ..HttpRetryConfig::default()
        })
        .unwrap();

        let req = client
            .inner()
            .get(format!("http://{addr}/drop-check"))
            .build()
            .unwrap();
        let resp = client.send(req).await.unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        assert!(dropped_before_sleep.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn oversleep_after_wake_never_dispatches_late_attempt() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = Arc::clone(&hits);

        let server = tokio::spawn(async move {
            let (mut sock1, _) = listener.accept().await.unwrap();
            hits_clone.fetch_add(1, Ordering::SeqCst);
            let mut req_buf = [0_u8; 512];
            let _ = sock1.read(&mut req_buf).await;
            // Send an incomplete 503 body so `hyper` closes the socket only when `run_retry_loop`
            // drops the discarded response right before awaiting `sleep_within_budget`.
            sock1
                .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4096\r\n\r\npart")
                .await
                .unwrap();

            let mut eof_buf = [0_u8; 16];
            while matches!(sock1.read(&mut eof_buf).await, Ok(n) if n > 0) {}
            drop(sock1);

            // Stall the current-thread runtime only after attempt 1 completed and the client
            // entered its retry backoff sleep, forcing wake after the 800ms budget expires.
            std::thread::sleep(Duration::from_millis(900));

            // Keep accepting so any buggy post-wake second attempt increments `hits`.
            while let Ok((mut sock, _)) = listener.accept().await {
                hits_clone.fetch_add(1, Ordering::SeqCst);
                let _ = sock.read(&mut req_buf).await;
                let _ = sock
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    )
                    .await;
                let _ = sock.shutdown().await;
            }
        });

        let client = ResilientHttpClient::new(HttpRetryConfig {
            max_attempts: 3,
            budget_ms: Some(800),
            attempt_timeout_ms: Some(5_000),
            base_delay_ms: 50,
            max_delay_ms: 50,
            jittered: false,
            breaker_threshold: Some(1),
            ..HttpRetryConfig::default()
        })
        .unwrap();

        let req = client
            .inner()
            .get(format!("http://{addr}/oversleep"))
            .build()
            .unwrap();
        let err = client.send(req).await.unwrap_err();
        server.abort();
        let _ = server.await;

        assert!(matches!(err, HttpResilienceError::Timeout));
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert_eq!(
            client.breaker.as_ref().unwrap().state(),
            neotales_resilience::BreakerState::Open
        );
    }
}
