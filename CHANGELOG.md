# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-14

### Added

- `ResilientHttpClient::with_builder`, `HttpRetryConfig::redirect_limit`,
  `ResilienceServiceProvider::with_client`, and `ResilienceServiceProvider::with_client_builder` for
  custom `reqwest` clients and redirect policies.
- `RetryBackoffMiddleware::try_new` for strict `RetryPolicyError` validation of attempts and delay
  bounds.
- `ResilientQueueDriver::allow_non_idempotent_writes` and `ResilientQueueDriver::inner`.
- `VaelThrottle::with_clock` for sharing one Unix-nanosecond `WallClock` domain with a backing store.
- Regression tests covering HTTP call budgets, oversleep cancellation, response drop before backoff,
  local builder and redirect error isolation, breaker generation checks, queue driver write safety,
  compound GCRA denial retention, sub-millisecond and same-span keys, bounded memory store limits,
  concurrent SQLite `DbapiCacheStore` racing, and second-boundary TTL retention.

### Changed

- Upgrade `neotales-retry`, `neotales-resilience`, `neotales-resilience-http`, and dev-dependency
  `vaelx-laravel-dbapi` to `0.1.0`.
- Align `reqwest` from `0.12` to `0.13` (`rustls-no-provider`, `json`, `query`, `form`) with
  `rustls` `ring` provider initialization and disabled nested `reqwest` retries on owned clients.
- Relax `laravel-rust` from `=0.2.0` to `0.2.0` (`default-features = false`).
- Exclude `.github/` and `RELEASE.md` from the packaged crate archive.
- Migrate retry delay math and `compute_delay` to `neotales-retry` `0.1.0` (`RetryPolicyError`,
  non-exhaustive `Delay` constructors, `Delay::FullJitter`, and bounded replay).
- Replace the custom `CircuitBreaker` in `src/queue.rs` with `neotales_resilience::CircuitBreaker`
  (`BreakerPermit` monotonic generation checks and neutral `ignore()` for permanent/local errors).
- Migrate `VaelThrottle` and `CacheRateLimitStore` to `GcraLimit`, `RateLimitStore::delete`, and
  `GcraRateLimiter::attempt_sequential` (preserving `RateLimit` as a compatibility re-export).
- Update `README.md` and `docs/resilience-and-throttling.md` to match `0.1.0` APIs, middleware
  ordering, `services.instance(registry)` registration, IP and CAS requirements, and sequential GCRA
  retention semantics.

### Security

- Enforce a single monotonic `budget_ms` deadline across outbound HTTP attempts and retry sleeps
  (including streaming requests), refusing waits past budget, re-checking after wake, and
  dropping discarded retry responses before sleeping.
- Isolate `reqwest` local builder and redirect policy errors (including one-shot requests) from
  retries and shared circuit-breaker failure counting.
- Strip URL credentials and query strings from `HttpResilienceError::Transport` via
  `reqwest::Error::without_url()`, omit inner clients and stores from `ResilientHttpClient` and
  `VaelThrottle` `Debug` output, and redact raw backend errors in `CacheRateLimitStore` and
  `VaelThrottle`.
- Reject `max_concurrency = Some(0)` with `InvalidPolicy::ZeroThreshold` and pass actual
  `max_delay_ms` bounds directly to `RetryPolicy::new`.
- Hash `VaelThrottle` partition keys with versioned, length-prefixed 256-bit SHA-256 including
  capacity and nanosecond span, deduplicate identical constraints, and pad non-zero
  `CacheRateLimitStore` TTLs across coarse 1-second store boundaries.
- Default `ResilientQueueDriver` to retrying read-only `sizes` queries only while forwarding
  `push`, `bulk`, `clear`, and `reserve` once unless explicitly opted in.

### Fixed

- Remove the unreachable `BreakerOpen` fallback in `ResilientHttpClient`.
- Replace the vacuous opt-in `POST` retry test with a verified 503-to-200 two-hit assertion.
- Harden CI and release workflows with `--locked`, `--deny yanked`, VaelJS `v0.0.0-alpha.15`,
  immutable tag lineage checks, isolated OIDC publish caches, and sparse-index digest verification.

[0.1.0]: https://github.com/neotales/rs-vaelx-laravel-resilience/releases/tag/v0.1.0
