//! Resilient scheduled callbacks powered by `neotales-retry` and `neotales-resilience`.

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use laravel::schedule::{Schedule, Task};
use neotales_resilience::{Bulkhead, CircuitBreaker};
use neotales_retry::RetryPolicy;

use crate::queue::{ErrorClass, ErrorClassifier, os_random_u64};

/// Resilience policy bundle applied to scheduled callbacks via
/// [`ResilientScheduleExt::call_with_resilience`].
#[derive(Clone)]
pub struct ResilientScheduleConfig {
    /// Retry policy applied to transient task failures.
    pub retry: RetryPolicy,
    /// Optional circuit breaker preventing repeated attempts while downstream dependencies fail.
    pub breaker: Option<CircuitBreaker>,
    /// Optional concurrency bulkhead bounding simultaneous executions.
    pub bulkhead: Option<Bulkhead>,
    /// Optional per-attempt timeout enforced across each retry attempt.
    pub attempt_timeout: Option<Duration>,
    /// Optional classifier distinguishing permanent from transient failures.
    pub classifier: Option<ErrorClassifier>,
}

impl fmt::Debug for ResilientScheduleConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResilientScheduleConfig")
            .field("retry", &self.retry)
            .field("breaker", &self.breaker)
            .field("bulkhead", &self.bulkhead)
            .field("attempt_timeout", &self.attempt_timeout)
            .field("has_classifier", &self.classifier.is_some())
            .finish()
    }
}

impl ResilientScheduleConfig {
    /// Creates a config driven by `retry`.
    #[must_use]
    pub const fn new(retry: RetryPolicy) -> Self {
        Self {
            retry,
            breaker: None,
            bulkhead: None,
            attempt_timeout: None,
            classifier: None,
        }
    }

    /// Attaches a circuit breaker to the schedule task pipeline.
    #[must_use]
    pub fn with_breaker(mut self, breaker: CircuitBreaker) -> Self {
        self.breaker = Some(breaker);
        self
    }

    /// Attaches a concurrency bulkhead to the schedule task pipeline.
    #[must_use]
    pub fn with_bulkhead(mut self, bulkhead: Bulkhead) -> Self {
        self.bulkhead = Some(bulkhead);
        self
    }

    /// Sets a per-attempt timeout for each retry invocation.
    #[must_use]
    pub const fn with_attempt_timeout(mut self, timeout: Duration) -> Self {
        self.attempt_timeout = Some(timeout);
        self
    }

    /// Sets an error classifier determining whether an error is transient or permanent.
    #[must_use]
    pub fn with_classifier<F>(mut self, classifier: F) -> Self
    where
        F: Fn(&laravel::Error) -> ErrorClass + Send + Sync + 'static,
    {
        self.classifier = Some(Arc::new(classifier));
        self
    }
}

/// Runs an async operation under [`RetryPolicy`] using OS CSPRNG jitter and Tokio sleep.
///
/// # Errors
///
/// Returns the last error produced when retries are exhausted, budget expires, or `is_transient`
/// returns `false`.
pub async fn run_with_retry_policy<T, F, Fut>(
    policy: RetryPolicy,
    mut is_transient: impl FnMut(&laravel::Error) -> bool,
    op: F,
) -> laravel::Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = laravel::Result<T>>,
{
    policy
        .run_async(
            op,
            |err| is_transient(err),
            os_random_u64,
            tokio::time::sleep,
        )
        .await
}

/// Runs an async operation through `config` (bulkhead -> circuit breaker -> retry + optional
/// per-attempt timeout) while keeping the returned future `Send`.
///
/// # Errors
///
/// Returns the operation error on permanent or exhausted failure, or a rejection or timeout error
/// when blocked by a breaker, bulkhead, or attempt timeout.
pub async fn run_with_pipeline<T, F, Fut>(
    config: &ResilientScheduleConfig,
    mut op: F,
) -> laravel::Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = laravel::Result<T>>,
{
    let _permit = if let Some(bulkhead) = &config.bulkhead {
        Some(
            bulkhead
                .try_acquire()
                .ok_or_else(|| laravel::Error::msg("scheduled task rejected: bulkhead full"))?,
        )
    } else {
        None
    };

    let breaker_permit =
        if let Some(breaker) = &config.breaker {
            Some(breaker.try_admit().map_err(|_| {
                laravel::Error::msg("scheduled task rejected: circuit breaker open")
            })?)
        } else {
            None
        };

    let timeout = config.attempt_timeout;
    let classifier = config.classifier.as_ref();
    let result = config
        .retry
        .run_async(
            || {
                let fut = op();
                async move {
                    match timeout {
                        Some(limit) => {
                            tokio::time::timeout(limit, fut).await.unwrap_or_else(|_| {
                                Err(laravel::Error::msg("scheduled task timed out"))
                            })
                        }
                        None => fut.await,
                    }
                }
            },
            |err| !matches!(classifier.map(|c| c(err)), Some(ErrorClass::Permanent)),
            os_random_u64,
            tokio::time::sleep,
        )
        .await;

    match result {
        Ok(value) => {
            if let Some(permit) = breaker_permit {
                let _ = permit.success();
            }
            Ok(value)
        }
        Err(err) => {
            if let Some(permit) = breaker_permit {
                let permanent = matches!(classifier.map(|c| c(&err)), Some(ErrorClass::Permanent));
                if permanent {
                    permit.ignore();
                } else {
                    let _ = permit.failure();
                }
            }
            Err(err)
        }
    }
}

/// Extension methods on [`Schedule`] for scheduling resilient async callbacks.
pub trait ResilientScheduleExt {
    /// Schedules an async callback named `name` that retries transient errors using `policy`.
    fn call_resilient<F, Fut>(&mut self, name: &str, policy: RetryPolicy, handler: F) -> &mut Task
    where
        F: Fn() -> Fut + Clone + Send + Sync + 'static,
        Fut: Future<Output = laravel::Result<()>> + Send + 'static;

    /// Schedules an async callback named `name` guarded by the full `config` resilience pipeline.
    fn call_with_resilience<F, Fut>(
        &mut self,
        name: &str,
        config: ResilientScheduleConfig,
        handler: F,
    ) -> &mut Task
    where
        F: Fn() -> Fut + Clone + Send + Sync + 'static,
        Fut: Future<Output = laravel::Result<()>> + Send + 'static;
}

impl ResilientScheduleExt for Schedule {
    fn call_resilient<F, Fut>(&mut self, name: &str, policy: RetryPolicy, handler: F) -> &mut Task
    where
        F: Fn() -> Fut + Clone + Send + Sync + 'static,
        Fut: Future<Output = laravel::Result<()>> + Send + 'static,
    {
        let task = self.call(move || {
            let handler = handler.clone();
            async move { run_with_retry_policy(policy, |_| true, &handler).await }
        });
        task.name(name)
    }

    fn call_with_resilience<F, Fut>(
        &mut self,
        name: &str,
        config: ResilientScheduleConfig,
        handler: F,
    ) -> &mut Task
    where
        F: Fn() -> Fut + Clone + Send + Sync + 'static,
        Fut: Future<Output = laravel::Result<()>> + Send + 'static,
    {
        let task = self.call(move || {
            let config = config.clone();
            let handler = handler.clone();
            async move { run_with_pipeline(&config, &handler).await }
        });
        task.name(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use neotales_resilience::BreakerState;
    use neotales_retry::Delay;

    #[tokio::test]
    async fn pipeline_ignores_permanent_errors_and_trips_on_transient_errors() {
        let breaker = CircuitBreaker::new(1, Duration::from_secs(30)).unwrap();
        let policy = RetryPolicy::new(3, Delay::fixed(Duration::from_millis(1))).unwrap();
        let config = ResilientScheduleConfig::new(policy)
            .with_breaker(breaker.clone())
            .with_classifier(|err| {
                if err.to_string().contains("fatal") {
                    ErrorClass::Permanent
                } else {
                    ErrorClass::Transient
                }
            });

        let err = run_with_pipeline(&config, || async {
            Err::<(), _>(laravel::Error::msg("fatal config error"))
        })
        .await
        .unwrap_err();
        assert!(err.to_string().contains("fatal"));
        assert_eq!(breaker.state(), BreakerState::Closed);

        let transient_err = run_with_pipeline(&config, || async {
            Err::<(), _>(laravel::Error::msg("transient socket timeout"))
        })
        .await
        .unwrap_err();
        assert!(transient_err.to_string().contains("transient"));
        assert_eq!(breaker.state(), BreakerState::Open);
    }
}
