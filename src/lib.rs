#![forbid(unsafe_code)]
//! Retry, backoff, circuit-breaker, and bulkhead policies for `laravel-rust` queues,
//! schedules, outbound HTTP calls, and HTTP route throttling using `neotales-retry`,
//! `neotales-resilience`, and `neotales-resilience-http`.

pub mod http;
mod queue;
mod schedule;
pub mod throttle;

pub use http::{
    HttpResilienceError, HttpRetryConfig, ResilienceServiceProvider, ResilientHttpClient,
};
pub use neotales_resilience::{
    BreakerPermit, BreakerRejected, BreakerState, Bulkhead, CircuitBreaker, GcraLimit,
    GcraLimit as RateLimit, GcraRateLimiter, InMemoryRateLimitStore, InMemoryStoreLimits,
    InvalidPolicy, ManualWallClock, Quota, RateLimitDecision, RateLimitError, RateLimitSleeper,
    RateLimitStore, RateLimitStoreError, SequentialCause, SequentialDecision, SystemWallClock,
    TooManyAttempts, WallClock,
};
pub use neotales_retry::{
    Delay, DelaySequence, RetryDecision, RetryOptions, RetryPolicy, RetryPolicyError,
};
pub use queue::{
    BulkheadMiddleware, CircuitBreakerMiddleware, ErrorClass, ErrorClassifier, ResilienceRegistry,
    ResilientQueueDriver, RetryBackoffMiddleware, compute_delay, os_random_u64,
};
pub use schedule::{
    ResilientScheduleConfig, ResilientScheduleExt, run_with_pipeline, run_with_retry_policy,
};
pub use throttle::{CacheRateLimitStore, TokioRateLimitSleeper, VaelThrottle};
