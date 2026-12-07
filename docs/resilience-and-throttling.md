# Resilience and throttling guide

`vaelx-laravel-resilience` integrates `neotales-retry`, `neotales-resilience`, and `neotales-resilience-http` with `laravel-rust` without using `unsafe` code (`#![forbid(unsafe_code)]`).

## Queue middleware and resilient drivers

- **`RetryBackoffMiddleware`**: Retries transient job failures inside `laravel::queue::Middleware` using `Delay::JitteredExponential`, OS CSPRNG jitter (`os_random_u64`), optional total budgets, and an `ErrorClassifier` so permanent errors fail immediately without wasting attempts.
- **`CircuitBreakerMiddleware`**: Wraps a `Send`-safe `CircuitBreaker` (`Closed` / `Open` / `HalfOpen` with half-open probe tracking) around job execution.
- **`BulkheadMiddleware`**: Bounds concurrent job execution with `neotales_resilience::Bulkhead`.
- **`ResilienceRegistry`**: Shares named `RetryPolicy`, `CircuitBreaker`, and `Bulkhead` instances across jobs and workers.
- **`ResilientQueueDriver`**: Wraps any `laravel::queue::Driver` so `push`, `later`, `pop`, `ack`, `release`, and `fail` calls retry transient backend failures under a `RetryPolicy`.

## Scheduled tasks

`ResilientScheduleExt` adds two helpers on `laravel::schedule::Schedule`:

- **`call_resilient(name, policy, handler)`**: Retries transient errors under `RetryPolicy` with OS CSPRNG jitter.
- **`call_with_resilience(name, config, handler)`**: Wraps callbacks in `ResilientScheduleConfig` (optional `Bulkhead`, optional `CircuitBreaker`, `RetryPolicy`, per-attempt Tokio timeout, and `ErrorClassifier`).

## Outbound HTTP resilience

`ResilientHttpClient` replaces unjittered backoff with:

- **Idempotency enforcement**: Only idempotent HTTP methods (with cloneable/rewindable bodies) retry automatically. Unsafe methods such as `POST` require explicit opt-in via `send_with_idempotency(req, true)` or `HttpRetryConfig::allow_non_idempotent = true`.
- **Server `Retry-After` capping**: Honors `Retry-After` on retryable statuses (`429`, `503`, etc.) up to `max_retry_after_ms`.
- **Circuit breaking and bulkheads**: Rejects requests fast with `HttpResilienceError::BreakerOpen` or `HttpResilienceError::BulkheadFull` when downstream services degrade.
- **Laravel container integration**: `ResilienceServiceProvider::new(HttpRetryConfig::default())` registers `ResilientHttpClient` and `Arc<ResilienceRegistry>` as singletons.

## GCRA rate limiting (`VaelThrottle`)

`VaelThrottle` implements `laravel::http::Middleware` backed by `neotales_resilience::GcraRateLimiter`:

- Constructors: `per_second`, `per_minute`, `per_hour`, `per_day`, `try_per`, and compound `.and(RateLimit)` quotas (automatically refunding earlier buckets if a stricter later quota denies).
- Partition keys: defaults to client IP, or override with `.global()`, `.by("partition")`, `.by_fn(|req| ...)`, and `.bucket("name")`.
- Backing store: defaults to a process-wide `InMemoryRateLimitStore`, or swap in `.with_store(Arc::new(CacheRateLimitStore::new(cache_store)))` for CAS-backed distributed rate limiting over any `laravel::cache::Store` (keys are SHA-256 hashed with a `"rate_limit:"` prefix).
- Response headers: adds `x-ratelimit-limit` and `x-ratelimit-remaining` on allowed responses (keeping the tightest remaining value across stacked throttles), and returns `429 Too Many Requests` JSON with `Retry-After`, `x-ratelimit-limit`, `x-ratelimit-remaining: 0`, and `x-ratelimit-reset` when denied.
