# vaelx-laravel-resilience

Retry, jittered backoff, circuit breakers, bulkheads, outbound HTTP resilience, and GCRA throttling for Laravel Rust.

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-vaelx-laravel-resilience)

By [x0craft](https://github.com/x0craft).

[![crates.io](https://img.shields.io/crates/v/vaelx-laravel-resilience.svg)](https://crates.io/crates/vaelx-laravel-resilience) [![docs.rs](https://docs.rs/vaelx-laravel-resilience/badge.svg)](https://docs.rs/vaelx-laravel-resilience) [![CI](https://github.com/neotales/rs-vaelx-laravel-resilience/actions/workflows/ci.yml/badge.svg)](https://github.com/neotales/rs-vaelx-laravel-resilience/actions/workflows/ci.yml)

## Install

```sh
cargo add vaelx-laravel-resilience
cargo add laravel-rust@0.2 --no-default-features
```

## What you can do 🛡️

**Guard queue jobs with jittered retries, circuit breakers, and bulkheads.** Attach `RetryBackoffMiddleware`, `CircuitBreakerMiddleware`, and `BulkheadMiddleware` to `#[job]` handlers, or wrap a `laravel::queue::Driver` in `ResilientQueueDriver`. Place `CircuitBreakerMiddleware` inside `RetryBackoffMiddleware` so job failures count before `RetryBackoffMiddleware` settles the attempt, and register named policies with `services.instance(registry)`.

```rust
use std::time::Duration;
use vaelx_laravel_resilience::{
    Bulkhead, BulkheadMiddleware, CircuitBreaker, CircuitBreakerMiddleware, Delay, ErrorClass,
    ResilienceRegistry, RetryBackoffMiddleware,
};

fn job_middleware() -> Result<
    (
        BulkheadMiddleware,
        RetryBackoffMiddleware,
        CircuitBreakerMiddleware,
    ),
    vaelx_laravel_resilience::InvalidPolicy,
> {
    let retry = RetryBackoffMiddleware::new(
        4,
        Delay::decorrelated_jitter(Duration::from_millis(25), Duration::from_secs(2)),
    )
    .with_classifier(|err| {
        if err.to_string().contains("fatal") {
            ErrorClass::Permanent
        } else {
            ErrorClass::Transient
        }
    });

    let _registry = ResilienceRegistry::new()
        .with_breaker("downstream", CircuitBreaker::new(5, Duration::from_secs(30))?)
        .with_bulkhead("downstream", Bulkhead::new(16, 0));

    Ok((
        BulkheadMiddleware::named("downstream", Duration::from_secs(10)),
        retry,
        CircuitBreakerMiddleware::named("downstream", Duration::from_secs(30)),
    ))
}
```

**Harden outbound HTTP calls.** Register `ResilienceServiceProvider` or build a `ResilientHttpClient` with decorrelated jitter, monotonic `budget_ms` deadlines, `Retry-After` capping, consecutive-failure circuit breaking, concurrency bulkheads, URL credential redaction, and explicit idempotency opt-in for `POST` and `PATCH`.

```rust
use vaelx_laravel_resilience::{HttpResilienceError, HttpRetryConfig, ResilientHttpClient};

async fn health_check() -> Result<(), HttpResilienceError> {
    let client = ResilientHttpClient::new(HttpRetryConfig {
        max_attempts: 3,
        breaker_threshold: Some(5),
        max_concurrency: Some(32),
        redirect_limit: Some(0),
        ..HttpRetryConfig::default()
    })?;

    let req = client.inner().get("https://example.test/health").build()?;
    let resp = client.send(req).await?;
    assert!(resp.status().is_success());
    Ok(())
}
```

**Throttle routes and protect scheduled tasks.** Enforce sequential GCRA route quotas with `VaelThrottle` backed by the bounded in-memory store or `CacheRateLimitStore` over any atomic CAS `laravel::cache::Store`, and run scheduled callbacks through `ResilientScheduleExt`. `VaelThrottle` defaults to client IP partitioning via `request.ip()`, so attach `ConnectInfo<SocketAddr>` or configure `trust_proxies` (otherwise callers fall back to `0.0.0.0`).

```rust
use std::time::Duration;
use vaelx_laravel_resilience::{GcraLimit, InvalidPolicy, VaelThrottle};

fn api_throttle() -> Result<VaelThrottle, InvalidPolicy> {
    Ok(VaelThrottle::per_minute(60)
        .and(GcraLimit::per(1_000, Duration::from_secs(86_400))?)
        .bucket("api"))
}
```

Read [the resilience and throttling guide](https://github.com/neotales/rs-vaelx-laravel-resilience/blob/dev/docs/resilience-and-throttling.md) for middleware ordering, queue driver write opt-in, schedule configuration, HTTP budget semantics, and distributed cache throttling.

## Licence

[MIT](https://github.com/neotales/rs-vaelx-laravel-resilience/blob/dev/LICENSE.md)
