//! HTTP integration tests for `VaelThrottle` and `CacheRateLimitStore`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel::Application;
use laravel::cache::Store;
use laravel::testing::prelude::*;
use neotales_resilience::{
    GcraLimit, InMemoryRateLimitStore, InMemoryStoreLimits, ManualWallClock, RateLimitError,
    RateLimitStore, RateLimitStoreError, StoreFuture, WallClock,
};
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

struct TempSqliteFile(PathBuf);

impl TempSqliteFile {
    fn new(label: &str) -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "vaelx-resilience-{label}-{}-{id}.sqlite3",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        Self(path)
    }
}

impl Drop for TempSqliteFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
        let wal = PathBuf::from(format!("{}-wal", self.0.display()));
        let shm = PathBuf::from(format!("{}-shm", self.0.display()));
        let _ = std::fs::remove_file(wal);
        let _ = std::fs::remove_file(shm);
    }
}

#[tokio::test]
async fn throttle_middleware_enforces_limits_compound_buckets_and_headers() {
    let denied = Arc::new(AtomicU64::new(0));
    let denied_hook = Arc::clone(&denied);
    let clock = Arc::new(ManualWallClock::new());
    let store = Arc::new(InMemoryRateLimitStore::with_clock(clock.clone()));

    let throttle = VaelThrottle::per_minute(2)
        .and(GcraLimit::per_day(5).unwrap())
        .bucket("login")
        .with_store(store)
        .with_clock(clock)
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
async fn compound_second_limit_denial_retains_first_charge_and_tightest_headers() {
    let denied = Arc::new(AtomicU64::new(0));
    let denied_hook = Arc::clone(&denied);
    let handler_calls = Arc::new(AtomicU64::new(0));
    let handler_calls_route = Arc::clone(&handler_calls);
    let clock = Arc::new(ManualWallClock::new());
    let store = Arc::new(InMemoryRateLimitStore::with_clock(clock.clone()));

    // First (shorter span) allows 5/min, second (longer span) allows only 1/day.
    let throttle = VaelThrottle::per_minute(5)
        .and(GcraLimit::per_day(1).unwrap())
        .bucket("compound-retains")
        .with_store(store.clone())
        .with_clock(clock.clone())
        .on_denied(move || {
            denied_hook.fetch_add(1, Ordering::Relaxed);
        });

    let minute_only = VaelThrottle::per_minute(5)
        .bucket("compound-retains")
        .with_store(store)
        .with_clock(clock);

    let app = configure_test_app()
        .with_routing(move |routing, _| {
            let t = throttle.clone();
            let m = minute_only.clone();
            let calls = Arc::clone(&handler_calls_route);
            routing.web(move |route| {
                route
                    .post("/export", move || {
                        let calls = Arc::clone(&calls);
                        async move {
                            calls.fetch_add(1, Ordering::SeqCst);
                            "ok"
                        }
                    })
                    .middleware(t);
                route.post("/minute-check", || async { "ok" }).middleware(m);
            });
        })
        .create();

    // First call succeeds: tightest remaining comes from 1/day (`limit = 1`, `remaining = 0`).
    let first = app.post("/export").await;
    first.assert_status(200);
    assert_eq!(first.header("x-ratelimit-limit"), Some("1"));
    assert_eq!(first.header("x-ratelimit-remaining"), Some("0"));
    assert_eq!(handler_calls.load(Ordering::SeqCst), 1);

    // Second call passes 5/min (consumes a second 5/min cell) and is denied by 1/day.
    let second = app.post("/export").await;
    second.assert_status(429);
    assert_eq!(second.header("x-ratelimit-limit"), Some("1"));
    assert_eq!(denied.load(Ordering::Relaxed), 1);
    assert_eq!(handler_calls.load(Ordering::SeqCst), 1);

    // Earlier 5/min charges were NOT refunded when 1/day denied (2 already used => remaining = 2 after 3rd).
    let minute_probe = app.post("/minute-check").await;
    minute_probe.assert_status(200);
    assert_eq!(minute_probe.header("x-ratelimit-limit"), Some("5"));
    assert_eq!(minute_probe.header("x-ratelimit-remaining"), Some("2"));
}

#[tokio::test]
async fn second_step_store_error_propagates_without_admitting_or_calling_denied_hook() {
    #[derive(Debug)]
    struct FailSecondWriteStore {
        writes: AtomicU64,
        inner: InMemoryRateLimitStore,
    }

    impl RateLimitStore for FailSecondWriteStore {
        fn get<'a>(
            &'a self,
            key: &'a str,
        ) -> StoreFuture<'a, Result<Option<String>, RateLimitStoreError>> {
            self.inner.get(key)
        }

        fn compare_and_swap<'a>(
            &'a self,
            key: &'a str,
            current: Option<&'a str>,
            new: String,
            ttl: Duration,
        ) -> StoreFuture<'a, Result<bool, RateLimitStoreError>> {
            if self.writes.fetch_add(1, Ordering::SeqCst) >= 1 {
                return Box::pin(async {
                    Err(RateLimitStoreError::new(
                        "secret-dsn-password-must-not-leak",
                    ))
                });
            }
            self.inner.compare_and_swap(key, current, new, ttl)
        }

        fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Result<(), RateLimitStoreError>> {
            self.inner.delete(key)
        }
    }

    let denied = Arc::new(AtomicU64::new(0));
    let denied_hook = Arc::clone(&denied);
    let handler_calls = Arc::new(AtomicU64::new(0));
    let handler_calls_route = Arc::clone(&handler_calls);
    let clock = Arc::new(ManualWallClock::new());
    let store = Arc::new(FailSecondWriteStore {
        writes: AtomicU64::new(0),
        inner: InMemoryRateLimitStore::with_clock(clock.clone()),
    });

    let throttle = VaelThrottle::per_minute(5)
        .and(GcraLimit::per_day(5).unwrap())
        .bucket("error-path")
        .with_store(store)
        .with_clock(clock)
        .on_denied(move || {
            denied_hook.fetch_add(1, Ordering::Relaxed);
        });

    let throttle_debug = format!("{throttle:?}");
    assert!(!throttle_debug.contains("FailSecondWriteStore"));
    assert!(!throttle_debug.contains("secret-dsn-password-must-not-leak"));

    let app = configure_test_app()
        .with_routing(move |routing, _| {
            let t = throttle.clone();
            let calls = Arc::clone(&handler_calls_route);
            routing.web(move |route| {
                route
                    .post("/fail-step", move || {
                        let calls = Arc::clone(&calls);
                        async move {
                            calls.fetch_add(1, Ordering::SeqCst);
                            "ok"
                        }
                    })
                    .middleware(t);
            });
        })
        .create();

    let resp = app.post("/fail-step").await;
    resp.assert_status(500);
    assert_eq!(handler_calls.load(Ordering::SeqCst), 0);
    assert_eq!(denied.load(Ordering::Relaxed), 0);
    let body_text = resp.text();
    assert!(!body_text.contains("secret-dsn-password-must-not-leak"));
}

#[tokio::test]
async fn same_span_different_capacities_identical_rules_sub_ms_and_long_keys_are_safe() {
    let clock = Arc::new(ManualWallClock::new());
    let store = Arc::new(InMemoryRateLimitStore::with_clock(clock.clone()));

    // Same span (per_minute) with different capacities (10 and 2) + an identical duplicate (2).
    let same_span = VaelThrottle::per_minute(10)
        .and(GcraLimit::per_minute(2).unwrap())
        .and(GcraLimit::per_minute(2).unwrap())
        .bucket("same-span")
        .with_store(store.clone())
        .with_clock(clock.clone())
        .by_fn(|_| "x".repeat(2048));

    // Distinct sub-millisecond spans: 1.0ms vs 1.5ms.
    let sub_ms = VaelThrottle::try_per(1, Duration::from_millis(1))
        .unwrap()
        .and(GcraLimit::per(2, Duration::from_micros(1_500)).unwrap())
        .bucket("sub-ms")
        .with_store(store)
        .with_clock(clock.clone())
        .by("caller");

    let app = configure_test_app()
        .with_routing(move |routing, _| {
            let t1 = same_span.clone();
            let t2 = sub_ms.clone();
            routing.web(move |route| {
                route.post("/same-span", || async { "ok" }).middleware(t1);
                route.post("/sub-ms", || async { "ok" }).middleware(t2);
            });
        })
        .create();

    // Long >256-byte extractor + same-span different/identical limits do not trigger 500 KeyTooLarge or DuplicateKey.
    app.post("/same-span").await.assert_status(200);
    app.post("/same-span").await.assert_status(200);
    app.post("/same-span").await.assert_status(429);

    // Sub-ms limits enforce cleanly without collapsing onto one millisecond bucket.
    app.post("/sub-ms").await.assert_status(200);
    app.post("/sub-ms").await.assert_status(429);
    clock.advance(Duration::from_millis(1));
    app.post("/sub-ms").await.assert_status(200);
}

#[tokio::test]
async fn bounded_in_memory_store_fails_closed_on_capacity_without_evicting_live_debt() {
    let clock = Arc::new(ManualWallClock::new());
    let store = Arc::new(InMemoryRateLimitStore::with_clock_and_limits(
        clock.clone(),
        InMemoryStoreLimits::default().with_max_entries(1),
    ));

    let throttle_a = VaelThrottle::per_minute(1)
        .bucket("cap")
        .with_store(store.clone())
        .with_clock(clock.clone())
        .by("tenant-a");
    let throttle_b = VaelThrottle::per_minute(1)
        .bucket("cap")
        .with_store(store)
        .with_clock(clock)
        .by("tenant-b");

    let app = configure_test_app()
        .with_routing(move |routing, _| {
            let ta = throttle_a.clone();
            let tb = throttle_b.clone();
            routing.web(move |route| {
                route.post("/a", || async { "ok" }).middleware(ta);
                route.post("/b", || async { "ok" }).middleware(tb);
            });
        })
        .create();

    // First tenant occupies the single entry in the store.
    app.post("/a").await.assert_status(200);
    // Second tenant exceeds max_entries = 1: fails closed (500), never evicts tenant-a.
    app.post("/b").await.assert_status(500);
    // Tenant-a's live debt is still intact and still denied with 429.
    app.post("/a").await.assert_status(429);
}

#[tokio::test]
async fn cache_rate_limit_store_enforces_single_winner_across_two_dbapi_sqlite_handles() {
    let db_file = TempSqliteFile::new("race");
    let cfg1 = vaelx_laravel_dbapi::DbapiConfig::sqlite(&db_file.0);
    let cfg2 = vaelx_laravel_dbapi::DbapiConfig::sqlite(&db_file.0);

    let m1 = vaelx_laravel_dbapi::DbapiManager::connect(&cfg1)
        .await
        .expect("connect handle 1");
    let m2 = vaelx_laravel_dbapi::DbapiManager::connect(&cfg2)
        .await
        .expect("connect handle 2");

    let cache1 = Arc::new(
        vaelx_laravel_dbapi::DbapiCacheStore::new(
            m1.default_pool().expect("pool 1"),
            "rate_limit_cache",
        )
        .expect("cache 1"),
    );
    let cache2 = Arc::new(
        vaelx_laravel_dbapi::DbapiCacheStore::new(
            m2.default_pool().expect("pool 2"),
            "rate_limit_cache",
        )
        .expect("cache 2"),
    );

    // Ensure schema exists before racing two independent SQLite pools on the same file.
    let _ = cache1.get("warmup").await.expect("warmup schema");

    let throttle1 = VaelThrottle::per_minute(1)
        .bucket("shared-sqlite-race")
        .with_store(Arc::new(CacheRateLimitStore::new(cache1)))
        .by("race-key");
    let throttle2 = VaelThrottle::per_minute(1)
        .bucket("shared-sqlite-race")
        .with_store(Arc::new(CacheRateLimitStore::new(cache2)))
        .by("race-key");

    let app1 = configure_test_app()
        .with_routing(move |routing, _| {
            let t = throttle1.clone();
            routing.web(move |route| {
                route.post("/ping", || async { "pong" }).middleware(t);
            });
        })
        .create();
    let app2 = configure_test_app()
        .with_routing(move |routing, _| {
            let t = throttle2.clone();
            routing.web(move |route| {
                route.post("/ping", || async { "pong" }).middleware(t);
            });
        })
        .create();

    let (r1, r2) = tokio::join!(app1.post("/ping"), app2.post("/ping"));
    let statuses = [r1.status(), r2.status()];
    assert!(
        statuses == [200, 429] || statuses == [429, 200],
        "expected exactly one 200 and one 429 across concurrent SQLite handles, got {statuses:?}"
    );

    // Next attempt from either handle stays denied.
    app1.post("/ping").await.assert_status(429);
    app2.post("/ping").await.assert_status(429);

    let _ = RateLimitError::ClockOutOfRange;
}

struct CoarseSecondStore {
    clock: Arc<ManualWallClock>,
    entries: Mutex<HashMap<String, (String, i64)>>,
}

impl CoarseSecondStore {
    fn now_secs(&self) -> i64 {
        i64::try_from(self.clock.now_nanos() / 1_000_000_000).unwrap_or(i64::MAX)
    }

    fn expiry_from_ttl(now_secs: i64, ttl: Duration) -> i64 {
        let ceil_secs = i64::try_from(ttl.as_secs()).unwrap_or(i64::MAX);
        let ceil_secs = if ttl.subsec_nanos() > 0 {
            ceil_secs.saturating_add(1)
        } else {
            ceil_secs
        };
        now_secs.saturating_add(ceil_secs)
    }
}

impl Store for CoarseSecondStore {
    fn get(&self, key: &str) -> impl std::future::Future<Output = laravel::Result<Option<String>>> {
        let now = self.now_secs();
        let entries = self.entries.lock().unwrap();
        std::future::ready(Ok(entries
            .get(key)
            .filter(|(_, exp)| *exp > now)
            .map(|(v, _)| v.clone())))
    }

    fn put(
        &self,
        key: &str,
        value: String,
        ttl: Duration,
    ) -> impl std::future::Future<Output = laravel::Result<()>> {
        let exp = Self::expiry_from_ttl(self.now_secs(), ttl);
        self.entries
            .lock()
            .unwrap()
            .insert(key.to_owned(), (value, exp));
        std::future::ready(Ok(()))
    }

    fn add(
        &self,
        key: &str,
        value: String,
        ttl: Duration,
    ) -> impl std::future::Future<Output = laravel::Result<bool>> {
        let now = self.now_secs();
        let exp = Self::expiry_from_ttl(now, ttl);
        let mut entries = self.entries.lock().unwrap();
        if entries
            .get(key)
            .is_some_and(|(_, existing)| *existing > now)
        {
            return std::future::ready(Ok(false));
        }
        entries.insert(key.to_owned(), (value, exp));
        std::future::ready(Ok(true))
    }

    fn increment(
        &self,
        _key: &str,
        _by: i64,
    ) -> impl std::future::Future<Output = laravel::Result<Option<i64>>> {
        std::future::ready(Ok(None))
    }

    fn forget(&self, key: &str) -> impl std::future::Future<Output = laravel::Result<bool>> {
        std::future::ready(Ok(self.entries.lock().unwrap().remove(key).is_some()))
    }

    fn flush(&self) -> impl std::future::Future<Output = laravel::Result<()>> {
        self.entries.lock().unwrap().clear();
        std::future::ready(Ok(()))
    }

    fn compare_and_swap(
        &self,
        key: &str,
        current: Option<&str>,
        new: String,
        ttl: Duration,
    ) -> impl std::future::Future<Output = laravel::Result<bool>> {
        let now = self.now_secs();
        let exp = Self::expiry_from_ttl(now, ttl);
        let mut entries = self.entries.lock().unwrap();
        let swapped = match (current, entries.get_mut(key)) {
            (None, Some((_, existing_exp))) if *existing_exp > now => false,
            (None, _) => {
                entries.insert(key.to_owned(), (new, exp));
                true
            }
            (Some(expected), Some((val, existing_exp)))
                if *existing_exp > now && val == expected =>
            {
                *val = new;
                *existing_exp = exp;
                true
            }
            _ => false,
        };
        std::future::ready(Ok(swapped))
    }
}

#[tokio::test]
async fn cache_rate_limit_store_retains_debt_across_second_boundary_in_single_clock_domain() {
    let clock = Arc::new(ManualWallClock::new());
    // Move to X.95 (1_700_000_000.95s).
    clock.advance(Duration::from_millis(950));

    let backend = Arc::new(CoarseSecondStore {
        clock: Arc::clone(&clock),
        entries: Mutex::new(HashMap::new()),
    });
    let store = Arc::new(CacheRateLimitStore::new(backend));

    let clock_for_throttle: Arc<dyn WallClock> = Arc::clone(&clock) as Arc<dyn WallClock>;
    let throttle = VaelThrottle::per_second(1)
        .bucket("second-boundary")
        .with_store(store)
        .with_clock(clock_for_throttle)
        .by("user-1");

    let app = configure_test_app()
        .with_routing(move |routing, _| {
            let t = throttle.clone();
            routing.web(move |route| {
                route.post("/tick", || async { "ok" }).middleware(t);
            });
        })
        .create();

    // At X.95, first request succeeds and writes TTL = 1s (padded by CacheRateLimitStore to 2s).
    app.post("/tick").await.assert_status(200);

    // Advance 100ms across the second boundary to X+1.05: debt MUST still deny!
    clock.advance(Duration::from_millis(100));
    app.post("/tick").await.assert_status(429);

    // Advance past the full 1s period (to X+2.05): slot has refilled and succeeds.
    clock.advance(Duration::from_secs(1));
    app.post("/tick").await.assert_status(200);
}
