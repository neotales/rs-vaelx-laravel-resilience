//! Queue middleware and driver wrappers backed by `neotales-retry` and `neotales-resilience`.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use laravel::queue::{Attempt, Driver, Middleware, Next, QueueSizes};
use neotales_resilience::{Bulkhead, CircuitBreaker};
use neotales_retry::{Delay, RetryPolicy, RetryPolicyError};

/// Error classification used by queue middleware and driver retry wrappers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorClass {
    /// Transient error eligible for retry, backoff, or breaker counting.
    Transient,
    /// Permanent error that should fail immediately without retrying or tripping breakers.
    Permanent,
}

/// Predicate deciding whether a [`laravel::Error`] should be retried or trip a breaker.
pub type ErrorClassifier = Arc<dyn Fn(&laravel::Error) -> ErrorClass + Send + Sync>;

static FALLBACK_RNG: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);

/// Maximum number of backoff steps replayed by [`compute_delay`] to prevent quadratic work on
/// large attempt counts.
const MAX_DELAY_REPLAY_STEPS: u32 = 128;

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

/// Container-managed registry storing named [`CircuitBreaker`] and [`Bulkhead`] policies
/// so serializable `#[job]` structs can reference shared policies by name via
/// [`CircuitBreakerMiddleware::named`] and [`BulkheadMiddleware::named`].
///
/// # Registration with `laravel-rust` 0.2
///
/// [`CircuitBreakerMiddleware::named`] and [`BulkheadMiddleware::named`] resolve bare
/// `ResilienceRegistry` via `laravel::resolve::<ResilienceRegistry>()`. Register your populated
/// registry directly using `services.instance(registry)` (because
/// [`ResilienceServiceProvider`](crate::ResilienceServiceProvider) binds `Arc<ResilienceRegistry>`
/// by default for 0.2 compatibility).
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

/// Computes the backoff delay for 1-based `attempt_number` under [`Delay`] using a validated
/// [`RetryPolicy`] delay sequence.
///
/// Replay steps are bounded at `128` to prevent unbounded work on large attempt numbers. If `delay`
/// sets `max < base`, `base` is clamped to `max` so this infallible helper remains total.
#[must_use]
pub fn compute_delay(
    delay: Delay,
    attempt_number: u32,
    mut random: impl FnMut() -> u64,
) -> Duration {
    if let Delay::Fixed(wait) = delay {
        return wait;
    }
    let steps = attempt_number.clamp(1, MAX_DELAY_REPLAY_STEPS);
    let policy = match RetryPolicy::new(steps, delay) {
        Ok(policy) => policy,
        Err(RetryPolicyError::MaxBelowBase { max, .. }) => {
            let normalized = match delay {
                Delay::Exponential { .. } => Delay::exponential(max, max),
                Delay::JitteredExponential { .. } => Delay::decorrelated_jitter(max, max),
                Delay::FullJitter { .. } => Delay::full_jitter(max, max),
                other => other,
            };
            match RetryPolicy::new(steps, normalized) {
                Ok(policy) => policy,
                Err(_) => return Duration::ZERO,
            }
        }
        Err(_) => return Duration::ZERO,
    };
    let mut sequence = policy.delays();
    let mut current = Duration::ZERO;
    for _ in 0..steps {
        current = sequence.next_delay(&mut random);
    }
    current
}

/// Job [`Middleware`] applying [`neotales_retry::Delay`] (fixed, exponential, decorrelated jitter,
/// or full jitter) before releasing transient failures back onto the queue.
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
    ///
    /// If `delay` configures `max < base`, `base` is clamped to `max` in
    /// [`Self::delay_for_attempt`]; use [`Self::try_new`] for strict [`RetryPolicyError`]
    /// validation.
    #[must_use]
    pub fn new(max_attempts: u32, delay: Delay) -> Self {
        Self {
            max_attempts: max_attempts.max(1),
            delay,
            classifier: None,
        }
    }

    /// Creates validated retry middleware without coercing `0` attempts or `max < base`.
    ///
    /// # Errors
    ///
    /// Returns [`RetryPolicyError`] when `max_attempts == 0` or `delay` has `max < base`.
    pub fn try_new(max_attempts: u32, delay: Delay) -> Result<Self, RetryPolicyError> {
        let _policy = RetryPolicy::new(max_attempts, delay)?;
        Ok(Self {
            max_attempts,
            delay,
            classifier: None,
        })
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
/// When the breaker is open or a half-open probe is already in flight, the job is not executed and
/// is released back onto the queue with `release_delay`.
///
/// # Middleware ordering
///
/// Place `CircuitBreakerMiddleware` **inside** [`RetryBackoffMiddleware`] (for example
/// `(BulkheadMiddleware, RetryBackoffMiddleware, CircuitBreakerMiddleware)`). In `laravel-rust`
/// 0.2, [`RetryBackoffMiddleware`] (and any handler or inner middleware that calls
/// [`Attempt::fail`] or [`Attempt::release`]) returns `Ok(())` to the outer middleware. If
/// `CircuitBreakerMiddleware` wraps [`RetryBackoffMiddleware`], or wraps a handler that settles
/// failures with `Ok(())`, those failures bypass failure counting and are treated as breaker
/// successes.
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
    ///
    /// Register the [`ResilienceRegistry`] directly with `services.instance(registry)`.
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
        let Ok(permit) = breaker.try_admit() else {
            attempt.release(self.release_delay);
            return Ok(());
        };
        match next.run().await {
            Ok(()) => {
                let _ = permit.success();
                Ok(())
            }
            Err(err) => {
                let permanent = matches!(
                    self.classifier.as_ref().map(|c| c(&err)),
                    Some(ErrorClass::Permanent)
                );
                if permanent {
                    permit.ignore();
                } else {
                    let _ = permit.failure();
                }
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
    /// Creates bulkhead middleware backed by `bulkhead`, releasing saturated jobs with
    /// `release_delay`.
    #[must_use]
    pub fn new(bulkhead: Bulkhead, release_delay: Duration) -> Self {
        Self {
            bulkhead: PolicyLookup::Inline(bulkhead),
            release_delay,
        }
    }

    /// Creates bulkhead middleware resolved by `name` from the container's [`ResilienceRegistry`].
    ///
    /// Register the [`ResilienceRegistry`] directly with `services.instance(registry)`.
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

/// Wraps any Laravel [`Driver`] with [`RetryPolicy`] around safe backend reads (`sizes`), with
/// explicit opt-in for retrying write mutations (`push`, `bulk`, `clear`).
///
/// By default (`allow_non_idempotent_writes = false`), only `sizes` retries transient failures.
/// `push`, `bulk`, `clear`, and `reserve` execute once so partial batch commits, lost
/// acknowledgements, and lease claims cannot duplicate, double-delete, or strand jobs.
#[derive(Clone)]
pub struct ResilientQueueDriver<D> {
    inner: D,
    policy: RetryPolicy,
    is_transient: Arc<dyn Fn(&laravel::Error) -> bool + Send + Sync>,
    allow_non_idempotent_writes: bool,
}

impl<D: fmt::Debug> fmt::Debug for ResilientQueueDriver<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResilientQueueDriver")
            .field("inner", &self.inner)
            .field("policy", &self.policy)
            .field(
                "allow_non_idempotent_writes",
                &self.allow_non_idempotent_writes,
            )
            .finish_non_exhaustive()
    }
}

impl<D> ResilientQueueDriver<D> {
    /// Wraps `inner` with `policy`, retrying read-only `sizes` queries on errors accepted by
    /// `is_transient` (all errors by default; filter with [`Self::retry_if`]).
    ///
    /// Mutations (`push`, `bulk`, `clear`) and lease claims (`reserve`) execute once unless write
    /// retries are explicitly enabled via [`Self::allow_non_idempotent_writes`].
    #[must_use]
    pub fn new(inner: D, policy: RetryPolicy) -> Self {
        Self {
            inner,
            policy,
            is_transient: Arc::new(|_| true),
            allow_non_idempotent_writes: false,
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

    /// Opts write operations (`push`, `bulk`, `clear`) into [`RetryPolicy`] retries when `allow`
    /// is `true`.
    ///
    /// Leave this `false` (the default) unless your backend deduplicates payloads and tolerates
    /// replaying partially committed batches or clearing newly arrived jobs after a lost response.
    #[must_use]
    pub const fn allow_non_idempotent_writes(mut self, allow: bool) -> Self {
        self.allow_non_idempotent_writes = allow;
        self
    }

    /// Borrows the wrapped queue driver.
    #[must_use]
    pub const fn inner(&self) -> &D {
        &self.inner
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
        if self.allow_non_idempotent_writes {
            self.run_retried(|| self.inner.push(queue, payload.clone(), delay))
                .await
        } else {
            self.inner.push(queue, payload, delay).await
        }
    }

    async fn reserve(&self, queues: &[String]) -> laravel::Result<Option<Self::Job>> {
        self.inner.reserve(queues).await
    }

    async fn clear(&self, queue: &str) -> laravel::Result<u64> {
        if self.allow_non_idempotent_writes {
            self.run_retried(|| self.inner.clear(queue)).await
        } else {
            self.inner.clear(queue).await
        }
    }

    async fn bulk(&self, queue: &str, payloads: Vec<String>) -> laravel::Result<()> {
        if self.allow_non_idempotent_writes {
            self.run_retried(|| self.inner.bulk(queue, payloads.clone()))
                .await
        } else {
            self.inner.bulk(queue, payloads).await
        }
    }

    async fn sizes(&self, queue: &str) -> laravel::Result<Option<QueueSizes>> {
        self.run_retried(|| self.inner.sizes(queue)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use neotales_resilience::BreakerState;

    #[test]
    fn compute_delay_supports_all_delay_shapes_and_bounds_replay() {
        let fixed = compute_delay(Delay::fixed(Duration::from_millis(25)), 5, || 0);
        assert_eq!(fixed, Duration::from_millis(25));

        let exp1 = compute_delay(
            Delay::exponential(Duration::from_millis(10), Duration::from_millis(35)),
            1,
            || 0,
        );
        let exp2 = compute_delay(
            Delay::exponential(Duration::from_millis(10), Duration::from_millis(35)),
            2,
            || 0,
        );
        let exp3 = compute_delay(
            Delay::exponential(Duration::from_millis(10), Duration::from_millis(35)),
            3,
            || 0,
        );
        assert_eq!(exp1, Duration::from_millis(10));
        assert_eq!(exp2, Duration::from_millis(20));
        assert_eq!(exp3, Duration::from_millis(35));

        let decorrelated_min = compute_delay(
            Delay::decorrelated_jitter(Duration::from_millis(10), Duration::from_millis(100)),
            1,
            || 0,
        );
        let decorrelated_max = compute_delay(
            Delay::decorrelated_jitter(Duration::from_millis(10), Duration::from_millis(100)),
            1,
            || u64::MAX,
        );
        assert_eq!(decorrelated_min, Duration::from_millis(10));
        assert_eq!(decorrelated_max, Duration::from_millis(30));

        let full_min = compute_delay(
            Delay::full_jitter(Duration::from_millis(10), Duration::from_millis(100)),
            2,
            || 0,
        );
        let full_max = compute_delay(
            Delay::full_jitter(Duration::from_millis(10), Duration::from_millis(100)),
            2,
            || u64::MAX,
        );
        assert_eq!(full_min, Duration::ZERO);
        assert_eq!(full_max, Duration::from_millis(20));

        // Large attempt counts must remain bounded rather than looping billions of times.
        let huge = compute_delay(
            Delay::decorrelated_jitter(Duration::from_millis(1), Duration::from_secs(5)),
            u32::MAX,
            || u64::MAX / 2,
        );
        assert!(huge <= Duration::from_secs(5));
    }

    #[test]
    fn retry_backoff_try_new_validates_bounds() {
        assert_eq!(
            RetryBackoffMiddleware::try_new(0, Delay::fixed(Duration::from_millis(1))).unwrap_err(),
            RetryPolicyError::ZeroAttempts
        );
        assert!(matches!(
            RetryBackoffMiddleware::try_new(
                2,
                Delay::exponential(Duration::from_millis(50), Duration::from_millis(10)),
            ),
            Err(RetryPolicyError::MaxBelowBase { .. })
        ));
    }

    #[test]
    fn circuit_breaker_generation_blocks_stale_close_and_dropped_probe_readmits() {
        let breaker = CircuitBreaker::new(1, Duration::ZERO).unwrap();

        let in_flight_from_epoch_0 = breaker.try_admit().unwrap();
        let tripper = breaker.try_admit().unwrap();
        let _ = tripper.failure();
        assert_eq!(breaker.state(), BreakerState::Open);

        let probe_1 = breaker.try_admit().unwrap();
        assert!(probe_1.is_probe());
        assert_eq!(breaker.state(), BreakerState::HalfOpen);

        // Stale completion from epoch 0 must not close the half-open breaker.
        let _ = in_flight_from_epoch_0.success();
        assert_eq!(breaker.state(), BreakerState::HalfOpen);
        assert!(breaker.try_admit().is_err());

        // Dropping an active half-open probe admits one replacement cleanly.
        drop(probe_1);
        let probe_2 = breaker.try_admit().unwrap();
        assert!(probe_2.is_probe());
        assert!(breaker.try_admit().is_err());
        let _ = probe_2.success();
        assert_eq!(breaker.state(), BreakerState::Closed);
    }
}
