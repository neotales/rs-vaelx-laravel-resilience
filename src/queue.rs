//! Queue middleware and driver wrappers backed by `neotales-retry` and `neotales-resilience`.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use laravel::queue::{Attempt, Driver, Middleware, Next, QueueSizes};
use neotales_resilience::{BreakerState, Bulkhead, InvalidPolicy};
use neotales_retry::{Delay, RetryPolicy};

/// Error classification used by queue middleware and driver retry wrappers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorClass {
    /// Transient error eligible for retry/backoff or breaker counting.
    Transient,
    /// Permanent error that should fail immediately without retrying.
    Permanent,
}

/// Predicate deciding whether a [`laravel::Error`] should be retried or trip a breaker.
pub type ErrorClassifier = Arc<dyn Fn(&laravel::Error) -> ErrorClass + Send + Sync>;

static FALLBACK_RNG: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);

/// Draws a 64-bit random value from the OS CSPRNG for jittered backoff.
#[must_use]
pub fn os_random_u64() -> u64 {
    let mut bytes = [0_u8; 8];
    if getrandom::fill(&mut bytes).is_ok() {
        u64::from_le_bytes(bytes)
    } else {
        // Fallback entropy mixer if OS RNG is temporarily unavailable.
        let x = FALLBACK_RNG.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);
        x.rotate_left(27).wrapping_mul(0xBF58_476D_1CE4_E5B9)
    }
}

#[derive(Debug)]
struct BreakerInner {
    state: BreakerState,
    consecutive_failures: u32,
    opened_at: Option<Instant>,
    probe_in_flight: bool,
}

/// `Send`-safe consecutive-failure circuit breaker using [`neotales_resilience::BreakerState`].
///
/// Built for `laravel::queue::Middleware` and `laravel::schedule::Schedule::call`, whose futures
/// must be `Send` (whereas `neotales_resilience::Pipeline::execute_async` currently boxes `!Send`
/// futures).
#[derive(Clone)]
pub struct CircuitBreaker {
    inner: Arc<std::sync::Mutex<BreakerInner>>,
    threshold: u32,
    break_for: Duration,
}

impl fmt::Debug for CircuitBreaker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CircuitBreaker")
            .field("state", &self.state())
            .field("threshold", &self.threshold)
            .field("break_for", &self.break_for)
            .finish_non_exhaustive()
    }
}

impl CircuitBreaker {
    /// Builds a breaker opening after `threshold` consecutive failures and staying open for
    /// `break_for`.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidPolicy::ZeroThreshold`] when `threshold` is zero.
    pub fn new(threshold: u32, break_for: Duration) -> Result<Self, InvalidPolicy> {
        if threshold == 0 {
            return Err(InvalidPolicy::ZeroThreshold);
        }
        Ok(Self {
            inner: Arc::new(std::sync::Mutex::new(BreakerInner {
                state: BreakerState::Closed,
                consecutive_failures: 0,
                opened_at: None,
                probe_in_flight: false,
            })),
            threshold,
            break_for,
        })
    }

    /// Returns the current [`BreakerState`].
    #[must_use]
    pub fn state(&self) -> BreakerState {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .state
    }

    pub(crate) fn admit(&self) -> Option<BreakerProbe<'_>> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match guard.state {
            BreakerState::Closed => Some(BreakerProbe {
                breaker: self,
                is_probe: false,
                settled: false,
            }),
            BreakerState::Open => {
                let elapsed = guard
                    .opened_at
                    .is_some_and(|t| t.elapsed() >= self.break_for);
                if elapsed && !guard.probe_in_flight {
                    guard.state = BreakerState::HalfOpen;
                    guard.probe_in_flight = true;
                    Some(BreakerProbe {
                        breaker: self,
                        is_probe: true,
                        settled: false,
                    })
                } else {
                    None
                }
            }
            BreakerState::HalfOpen => {
                if guard.probe_in_flight {
                    None
                } else {
                    guard.probe_in_flight = true;
                    Some(BreakerProbe {
                        breaker: self,
                        is_probe: true,
                        settled: false,
                    })
                }
            }
        }
    }

    fn settle(&self, is_probe: bool, succeeded: bool, count_failure: bool) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if is_probe {
            guard.probe_in_flight = false;
        }
        if succeeded {
            guard.consecutive_failures = 0;
            guard.state = BreakerState::Closed;
            guard.opened_at = None;
            return;
        }
        if !count_failure {
            return;
        }
        guard.consecutive_failures = guard.consecutive_failures.saturating_add(1);
        if is_probe || guard.consecutive_failures >= self.threshold {
            guard.state = BreakerState::Open;
            guard.opened_at = Some(Instant::now());
            guard.consecutive_failures = 0;
        }
    }
}

pub(crate) struct BreakerProbe<'a> {
    breaker: &'a CircuitBreaker,
    is_probe: bool,
    settled: bool,
}

impl BreakerProbe<'_> {
    pub(crate) fn record_success(mut self) {
        self.settled = true;
        self.breaker.settle(self.is_probe, true, false);
    }

    pub(crate) fn record_failure(mut self, count_failure: bool) {
        self.settled = true;
        self.breaker.settle(self.is_probe, false, count_failure);
    }
}

impl Drop for BreakerProbe<'_> {
    fn drop(&mut self) {
        if self.is_probe && !self.settled {
            let mut guard = self
                .breaker
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.probe_in_flight = false;
        }
    }
}

/// Container-managed registry storing named [`CircuitBreaker`] and [`Bulkhead`] policies
/// so serializable `#[job]` structs can reference shared policies by name via
/// [`CircuitBreakerMiddleware::named`] and [`BulkheadMiddleware::named`].
#[derive(Default, Clone, Debug)]
pub struct ResilienceRegistry {
    breakers: BTreeMap<String, CircuitBreaker>,
    bulkheads: BTreeMap<String, Bulkhead>,
}

impl ResilienceRegistry {
    /// Creates an empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a named [`CircuitBreaker`], replacing any existing entry with the same name.
    pub fn insert_breaker(
        &mut self,
        name: impl Into<String>,
        breaker: CircuitBreaker,
    ) -> &mut Self {
        self.breakers.insert(name.into(), breaker);
        self
    }

    /// Builder-style registration of a named [`CircuitBreaker`].
    #[must_use]
    pub fn with_breaker(mut self, name: impl Into<String>, breaker: CircuitBreaker) -> Self {
        self.insert_breaker(name, breaker);
        self
    }

    /// Registers a named [`Bulkhead`], replacing any existing entry with the same name.
    pub fn insert_bulkhead(&mut self, name: impl Into<String>, bulkhead: Bulkhead) -> &mut Self {
        self.bulkheads.insert(name.into(), bulkhead);
        self
    }

    /// Builder-style registration of a named [`Bulkhead`].
    #[must_use]
    pub fn with_bulkhead(mut self, name: impl Into<String>, bulkhead: Bulkhead) -> Self {
        self.insert_bulkhead(name, bulkhead);
        self
    }

    /// Looks up a registered [`CircuitBreaker`] by name.
    #[must_use]
    pub fn breaker(&self, name: &str) -> Option<&CircuitBreaker> {
        self.breakers.get(name)
    }

    /// Looks up a registered [`Bulkhead`] by name.
    #[must_use]
    pub fn bulkhead(&self, name: &str) -> Option<&Bulkhead> {
        self.bulkheads.get(name)
    }
}

/// Computes the backoff delay for 1-based `attempt_number` under [`Delay`].
#[must_use]
pub fn compute_delay(
    delay: Delay,
    attempt_number: u32,
    mut random: impl FnMut() -> u64,
) -> Duration {
    let steps = attempt_number.max(1);
    match delay {
        Delay::Fixed(wait) => wait,
        Delay::Exponential { base, max } => {
            let mut wait = base.min(max);
            for _ in 1..steps {
                wait = wait.saturating_mul(2).min(max);
            }
            wait
        }
        Delay::JitteredExponential { base, max } => {
            let mut previous: Option<Duration> = None;
            let mut current = base.min(max);
            for _ in 0..steps {
                let ceiling = previous.map_or(base.saturating_mul(3), |p| p.saturating_mul(3));
                current = between_duration(base, ceiling, &mut random).min(max);
                previous = Some(current);
            }
            current
        }
    }
}

fn between_duration(low: Duration, high: Duration, random: &mut impl FnMut() -> u64) -> Duration {
    let floor = low.as_nanos();
    let ceiling = high.as_nanos();
    if ceiling <= floor {
        return low;
    }
    let offset = u128::from(random()) % (ceiling - floor + 1);
    let nanos = u64::try_from(floor + offset).unwrap_or(u64::MAX);
    Duration::from_nanos(nanos)
}

/// Job [`Middleware`] applying [`neotales_retry::Delay`] (fixed, exponential, or jittered)
/// before releasing transient failures back onto the queue.
///
/// Errors classified as [`ErrorClass::Permanent`] or attempts reaching `max_attempts` fail
/// immediately via [`Attempt::fail`].
#[derive(Clone)]
pub struct RetryBackoffMiddleware {
    max_attempts: u32,
    delay: Delay,
    classifier: Option<ErrorClassifier>,
}

impl fmt::Debug for RetryBackoffMiddleware {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RetryBackoffMiddleware")
            .field("max_attempts", &self.max_attempts)
            .field("delay", &self.delay)
            .field("has_classifier", &self.classifier.is_some())
            .finish()
    }
}

impl RetryBackoffMiddleware {
    /// Creates retry middleware capping execution at `max_attempts` (minimum `1`).
    #[must_use]
    pub fn new(max_attempts: u32, delay: Delay) -> Self {
        Self {
            max_attempts: max_attempts.max(1),
            delay,
            classifier: None,
        }
    }

    /// Attaches a custom error classifier deciding transient vs permanent errors.
    #[must_use]
    pub fn with_classifier<F>(mut self, classifier: F) -> Self
    where
        F: Fn(&laravel::Error) -> ErrorClass + Send + Sync + 'static,
    {
        self.classifier = Some(Arc::new(classifier));
        self
    }

    /// Previews the delay computed for `attempt_number`.
    #[must_use]
    pub fn delay_for_attempt(&self, attempt_number: u32) -> Duration {
        compute_delay(self.delay, attempt_number, os_random_u64)
    }
}

impl Middleware for RetryBackoffMiddleware {
    async fn handle(self, attempt: &Attempt, next: Next) -> laravel::Result<()> {
        match next.run().await {
            Ok(()) => Ok(()),
            Err(err) => {
                let class = self
                    .classifier
                    .as_ref()
                    .map_or(ErrorClass::Transient, |classify| classify(&err));
                if class == ErrorClass::Permanent || attempt.number() >= self.max_attempts {
                    attempt.fail(err);
                } else {
                    let wait = self.delay_for_attempt(attempt.number());
                    attempt.release(wait);
                }
                Ok(())
            }
        }
    }
}

enum PolicyLookup<T> {
    Inline(T),
    Named(String),
}

impl<T: fmt::Debug> fmt::Debug for PolicyLookup<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Inline(v) => f.debug_tuple("Inline").field(v).finish(),
            Self::Named(n) => f.debug_tuple("Named").field(n).finish(),
        }
    }
}

impl<T: Clone> Clone for PolicyLookup<T> {
    fn clone(&self) -> Self {
        match self {
            Self::Inline(v) => Self::Inline(v.clone()),
            Self::Named(n) => Self::Named(n.clone()),
        }
    }
}

/// Job [`Middleware`] protecting job handlers with a shared [`CircuitBreaker`].
///
/// When the breaker is open, the job is not executed and is released back onto the queue with
/// `release_delay`.
#[derive(Clone)]
pub struct CircuitBreakerMiddleware {
    breaker: PolicyLookup<CircuitBreaker>,
    release_delay: Duration,
    classifier: Option<ErrorClassifier>,
}

impl fmt::Debug for CircuitBreakerMiddleware {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CircuitBreakerMiddleware")
            .field("breaker", &self.breaker)
            .field("release_delay", &self.release_delay)
            .field("has_classifier", &self.classifier.is_some())
            .finish()
    }
}

impl CircuitBreakerMiddleware {
    /// Creates circuit-breaker middleware releasing rejected jobs after `release_delay`.
    #[must_use]
    pub fn new(breaker: CircuitBreaker, release_delay: Duration) -> Self {
        Self {
            breaker: PolicyLookup::Inline(breaker),
            release_delay,
            classifier: None,
        }
    }

    /// Creates circuit-breaker middleware resolved by `name` from the container's
    /// [`ResilienceRegistry`].
    #[must_use]
    pub fn named(name: impl Into<String>, release_delay: Duration) -> Self {
        Self {
            breaker: PolicyLookup::Named(name.into()),
            release_delay,
            classifier: None,
        }
    }

    /// Attaches a classifier mapping permanent errors so they do not trip the breaker.
    #[must_use]
    pub fn with_classifier<F>(mut self, classifier: F) -> Self
    where
        F: Fn(&laravel::Error) -> ErrorClass + Send + Sync + 'static,
    {
        self.classifier = Some(Arc::new(classifier));
        self
    }

    async fn resolve_breaker(&self) -> laravel::Result<CircuitBreaker> {
        match &self.breaker {
            PolicyLookup::Inline(breaker) => Ok(breaker.clone()),
            PolicyLookup::Named(name) => {
                let registry = laravel::resolve::<ResilienceRegistry>().await?;
                registry.breaker(name).cloned().ok_or_else(|| {
                    laravel::Error::msg(format!(
                        "circuit breaker `{name}` is not registered in ResilienceRegistry"
                    ))
                })
            }
        }
    }
}

impl Middleware for CircuitBreakerMiddleware {
    async fn handle(self, attempt: &Attempt, next: Next) -> laravel::Result<()> {
        let breaker = self.resolve_breaker().await?;
        let Some(probe) = breaker.admit() else {
            attempt.release(self.release_delay);
            return Ok(());
        };
        match next.run().await {
            Ok(()) => {
                probe.record_success();
                Ok(())
            }
            Err(err) => {
                let count_failure = !matches!(
                    self.classifier.as_ref().map(|c| c(&err)),
                    Some(ErrorClass::Permanent)
                );
                probe.record_failure(count_failure);
                Err(err)
            }
        }
    }
}

/// Job [`Middleware`] capping concurrent job execution via [`Bulkhead`].
///
/// When every in-flight slot is busy, the middleware immediately releases the job back onto the
/// queue after `release_delay` without blocking worker tasks.
#[derive(Clone, Debug)]
pub struct BulkheadMiddleware {
    bulkhead: PolicyLookup<Bulkhead>,
    release_delay: Duration,
}

impl BulkheadMiddleware {
    /// Creates bulkhead middleware backed by `bulkhead`, releasing saturated jobs with `release_delay`.
    #[must_use]
    pub fn new(bulkhead: Bulkhead, release_delay: Duration) -> Self {
        Self {
            bulkhead: PolicyLookup::Inline(bulkhead),
            release_delay,
        }
    }

    /// Creates bulkhead middleware resolved by `name` from the container's [`ResilienceRegistry`].
    #[must_use]
    pub fn named(name: impl Into<String>, release_delay: Duration) -> Self {
        Self {
            bulkhead: PolicyLookup::Named(name.into()),
            release_delay,
        }
    }

    async fn resolve_bulkhead(&self) -> laravel::Result<Bulkhead> {
        match &self.bulkhead {
            PolicyLookup::Inline(bulkhead) => Ok(bulkhead.clone()),
            PolicyLookup::Named(name) => {
                let registry = laravel::resolve::<ResilienceRegistry>().await?;
                registry.bulkhead(name).cloned().ok_or_else(|| {
                    laravel::Error::msg(format!(
                        "bulkhead `{name}` is not registered in ResilienceRegistry"
                    ))
                })
            }
        }
    }
}

impl Middleware for BulkheadMiddleware {
    async fn handle(self, attempt: &Attempt, next: Next) -> laravel::Result<()> {
        let bulkhead = self.resolve_bulkhead().await?;
        if let Some(_permit) = bulkhead.try_acquire() {
            next.run().await
        } else {
            attempt.release(self.release_delay);
            Ok(())
        }
    }
}

/// Wraps any Laravel [`Driver`] with [`RetryPolicy`] around backend operations (`push`, `reserve`,
/// `clear`, `bulk`, `sizes`).
#[derive(Clone)]
pub struct ResilientQueueDriver<D> {
    inner: D,
    policy: RetryPolicy,
    is_transient: Arc<dyn Fn(&laravel::Error) -> bool + Send + Sync>,
}

impl<D: fmt::Debug> fmt::Debug for ResilientQueueDriver<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResilientQueueDriver")
            .field("inner", &self.inner)
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

impl<D> ResilientQueueDriver<D> {
    /// Wraps `inner` with `policy`, retrying every driver error up to the policy's limits.
    #[must_use]
    pub fn new(inner: D, policy: RetryPolicy) -> Self {
        Self {
            inner,
            policy,
            is_transient: Arc::new(|_| true),
        }
    }

    /// Customizes which driver errors trigger retries.
    #[must_use]
    pub fn retry_if<F>(mut self, predicate: F) -> Self
    where
        F: Fn(&laravel::Error) -> bool + Send + Sync + 'static,
    {
        self.is_transient = Arc::new(predicate);
        self
    }

    async fn run_retried<T, F, Fut>(&self, op: F) -> laravel::Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = laravel::Result<T>>,
    {
        self.policy
            .run_async(
                op,
                |err| (self.is_transient)(err),
                os_random_u64,
                tokio::time::sleep,
            )
            .await
    }
}

impl<D: Driver> Driver for ResilientQueueDriver<D> {
    type Job = D::Job;

    async fn push(&self, queue: &str, payload: String, delay: Duration) -> laravel::Result<()> {
        self.run_retried(|| self.inner.push(queue, payload.clone(), delay))
            .await
    }

    async fn reserve(&self, queues: &[String]) -> laravel::Result<Option<Self::Job>> {
        self.run_retried(|| self.inner.reserve(queues)).await
    }

    async fn clear(&self, queue: &str) -> laravel::Result<u64> {
        self.run_retried(|| self.inner.clear(queue)).await
    }

    async fn bulk(&self, queue: &str, payloads: Vec<String>) -> laravel::Result<()> {
        self.run_retried(|| self.inner.bulk(queue, payloads.clone()))
            .await
    }

    async fn sizes(&self, queue: &str) -> laravel::Result<Option<QueueSizes>> {
        self.run_retried(|| self.inner.sizes(queue)).await
    }
}
