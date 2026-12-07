//! HTTP integration tests for `VaelThrottle` and `CacheRateLimitStore`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use laravel::Application;
use laravel::testing::prelude::*;
use neotales_resilience::{InMemoryRateLimitStore, ManualWallClock, RateLimit};
use vaelx_laravel_resilience::{CacheRateLimitStore, VaelThrottle};

fn configure_test_app() -> laravel::foundation::ApplicationBuilder {
    Application::configure()
        .with_env(
            "APP_KEY",
            "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        )
        .with_env("APP_ENV", "testing")
        .with_middleware(|mw, _| {
            mw.remove::<laravel::http::middleware::PreventRequestForgery>();
        })
}

#[tokio::test]
async fn throttle_middleware_enforces_limits_compound_buckets_and_headers() {
    let denied = Arc::new(AtomicU64::new(0));
    let denied_hook = Arc::clone(&denied);
    let clock = Arc::new(ManualWallClock::new());
    let store = Arc::new(InMemoryRateLimitStore::with_clock(clock));

    let throttle = VaelThrottle::per_minute(2)
        .and(RateLimit::per_day(5).unwrap())
        .bucket("login")
        .with_store(store)
        .on_denied(move || {
            denied_hook.fetch_add(1, Ordering::Relaxed);
        });

    let app = configure_test_app()
        .with_routing(move |routing, _| {
            let t1 = throttle.clone();
            let t2 = throttle.clone();
            routing.web(move |route| {
                route.post("/sign-in", || async { "ok" }).middleware(t1);
                route
                    .post("/other", || async { "ok" })
                    .middleware(t2.by("fixed-key"));
            });
        })
        .create();

    let r1 = app.post("/sign-in").await;
    r1.assert_status(200);
    assert_eq!(r1.header("x-ratelimit-limit"), Some("2"));
    assert_eq!(r1.header("x-ratelimit-remaining"), Some("1"));

    let r2 = app.post("/sign-in").await;
    r2.assert_status(200);
    assert_eq!(r2.header("x-ratelimit-remaining"), Some("0"));

    let r3 = app.post("/sign-in").await;
    r3.assert_status(429);
    assert!(r3.header("retry-after").is_some());
    assert_eq!(r3.header("x-ratelimit-limit"), Some("2"));
    assert_eq!(r3.header("x-ratelimit-remaining"), Some("0"));
    assert!(r3.header("x-ratelimit-reset").is_some());
    assert_eq!(denied.load(Ordering::Relaxed), 1);

    // A separate `.by(...)` partition still has its own quota.
    app.post("/other").await.assert_status(200);
}

#[tokio::test]
async fn cache_rate_limit_store_works_with_dbapi_cache_store() {
    let db_cfg = vaelx_laravel_dbapi::DbapiConfig::sqlite_memory();
    let manager = vaelx_laravel_dbapi::DbapiManager::connect(&db_cfg)
        .await
        .expect("connect sqlite memory dbapi");
    let pool = manager.default_pool().expect("default pool");
    let cache = Arc::new(
        vaelx_laravel_dbapi::DbapiCacheStore::new(pool, "rate_limit_cache")
            .expect("create DbapiCacheStore"),
    );
    let store = Arc::new(CacheRateLimitStore::new(cache));
    let throttle = VaelThrottle::per_minute(1)
        .bucket("dbapi-backed")
        .with_store(store);

    let app = configure_test_app()
        .with_routing(move |routing, _| {
            let t = throttle.clone();
            routing.web(move |route| {
                route.post("/ping", || async { "pong" }).middleware(t);
            });
        })
        .create();

    app.post("/ping").await.assert_status(200);
    app.post("/ping").await.assert_status(429);
}
