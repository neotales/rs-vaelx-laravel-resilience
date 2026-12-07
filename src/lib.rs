#![forbid(unsafe_code)]
//! Retry, backoff, circuit-breaker, and bulkhead policies for `laravel-rust` queues,
//! schedules, and outbound HTTP calls using `neotales-retry`, `neotales-resilience`, and
//! `neotales-resilience-http`.

pub mod http;
mod queue;
mod schedule;
pub mod throttle;

pub use http::{
    HttpResilienceError, HttpRetryConfig, ResilienceServiceProvider, ResilientHttpClient,
};
pub use neotales_resilience::{
    BreakerState, Bulkhead, GcraRateLimiter, InMemoryRateLimitStore,
    InvalidPolicy as PolicyInvalid, Quota, RateLimit, RateLimitError, RateLimitStore,
    TooManyAttempts,
};
pub use neotales_retry::{Delay, InvalidPolicy, RetryPolicy};
pub use queue::{
    BulkheadMiddleware, CircuitBreaker, CircuitBreakerMiddleware, ErrorClass, ErrorClassifier,
    ResilienceRegistry, ResilientQueueDriver, RetryBackoffMiddleware, compute_delay, os_random_u64,
};
pub use schedule::{
    ResilientScheduleConfig, ResilientScheduleExt, run_with_pipeline, run_with_retry_policy,
};
pub use throttle::{CacheRateLimitStore, TokioRateLimitSleeper, VaelThrottle};
