# vaelx-laravel-resilience

Retry, jittered backoff, circuit breakers, bulkheads, outbound HTTP resilience, and GCRA throttling for Laravel Rust.

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-vaelx-laravel-resilience)

By [x0craft](https://github.com/x0craft).

[![crates.io](https://img.shields.io/crates/v/vaelx-laravel-resilience.svg)](https://crates.io/crates/vaelx-laravel-resilience) [![docs.rs](https://docs.rs/vaelx-laravel-resilience/badge.svg)](https://docs.rs/vaelx-laravel-resilience) [![CI](https://github.com/neotales/rs-vaelx-laravel-resilience/actions/workflows/ci.yml/badge.svg)](https://github.com/neotales/rs-vaelx-laravel-resilience/actions/workflows/ci.yml)

## Install

```sh
cargo add vaelx-laravel-resilience
cargo add laravel-rust --no-default-features
```

## What you can do 🛡️

**Guard queue jobs with jittered retries, circuit breakers, and bulkheads.** Attach `RetryBackoffMiddleware`, `CircuitBreakerMiddleware`, and `BulkheadMiddleware` directly to `#[job]` handlers, or wrap an entire queue driver with `ResilientQueueDriver`.

```rust,no_run
use std::time::Duration;
use vaelx_laravel_resilience::{Delay, ErrorClass, RetryBackoffMiddleware};

let middleware = RetryBackoffMiddleware::new(
    4,
    Delay::JitteredExponential {
        base: Duration::from_millis(25),
        max: Duration::from_secs(2),
    },
)
.with_classifier(|err| {
    if err.to_string().contains("fatal") {
        ErrorClass::Permanent
    } else {
        ErrorClass::Transient
    }
});
# let _ = middleware;
```

**Harden outbound HTTP calls.** Register `ResilienceServiceProvider` or build a `ResilientHttpClient` with decorrelated jitter, `Retry-After` capping, consecutive-failure circuit breaking, concurrency bulkheads, and explicit idempotency opt-in for unsafe methods such as `POST`.

```rust,no_run
use vaelx_laravel_resilience::{HttpRetryConfig, ResilientHttpClient};

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let client = ResilientHttpClient::new(HttpRetryConfig {
    max_attempts: 3,
    breaker_threshold: Some(5),
    max_concurrency: Some(32),
    ..HttpRetryConfig::default()
})?;

let req = client.inner().get("https://example.test/health").build()?;
let resp = client.send(req).await?;
# let _ = resp;
# Ok(())
# }
```

**Protect scheduled callbacks and HTTP routes.** Call `schedule.call_with_resilience(...)` for retry + breaker + bulkhead pipelines on `laravel::schedule::Schedule`, and enforce single or compound GCRA route quotas with `VaelThrottle` backed by memory or `CacheRateLimitStore`.

Read [the resilience and throttling guide](docs/resilience-and-throttling.md) for queue driver wiring, schedule configuration, HTTP idempotency rules, and distributed cache throttling.

## Licence

[MIT](LICENSE.md)
