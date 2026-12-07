//! Integration tests for `vaelx-laravel-resilience`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use base64::Engine as _;
use laravel::Application;
use laravel::container::Inject;
use laravel::queue::{Driver, QueueSizes, Queueable, Reservation, ReservedJob, job};
use laravel::testing::{MakesConsoleRequests as _, RunsJobs as _};
use vaelx_laravel_dbapi::{DbapiConfig, DbapiExt, DbapiFailedJobs, DbapiManager};
use vaelx_laravel_resilience::{
    BreakerState, Bulkhead, BulkheadMiddleware, CircuitBreaker, CircuitBreakerMiddleware, Delay,
    ErrorClass, ResilienceRegistry, ResilientQueueDriver, ResilientScheduleConfig,
    ResilientScheduleExt as _, RetryBackoffMiddleware, RetryPolicy,
};

fn test_app_key() -> String {
    format!(
        "base64:{}",
        base64::engine::general_purpose::STANDARD.encode([0x22_u8; 32])
    )
}

#[derive(Default)]
struct RetryTracker {
    attempts: AtomicUsize,
    succeeded: AtomicUsize,
    fail_threshold: usize,
    permanent_error: bool,
}

#[derive(Queueable)]
struct FlakySyncJob {
    id: u64,
}

#[job(name = "resilience_test.flaky_sync", tries = 10)]
impl FlakySyncJob {
    fn middleware(&self) -> RetryBackoffMiddleware {
        let _ = self.id;
        RetryBackoffMiddleware::new(
            4,
            Delay::JitteredExponential {
                base: Duration::from_millis(5),
                max: Duration::from_millis(20),
            },
        )
        .with_classifier(|err| {
            if err.to_string().contains("fatal") {
                ErrorClass::Permanent
            } else {
                ErrorClass::Transient
            }
        })
    }

    async fn handle(self, tracker: Inject<RetryTracker>) -> laravel::Result<()> {
        tokio::task::yield_now().await;
        let _ = self.id;
        let attempt = tracker.attempts.fetch_add(1, Ordering::SeqCst) + 1;
        if tracker.permanent_error {
            return Err(laravel::Error::msg("fatal schema mismatch"));
        }
        if attempt < tracker.fail_threshold {
            return Err(laravel::Error::msg("transient upstream timeout"));
        }
        tracker.succeeded.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn retry_backoff_middleware_retries_transient_and_fails_fast_on_permanent() {
    let tracker = Arc::new(RetryTracker {
        attempts: AtomicUsize::new(0),
        succeeded: AtomicUsize::new(0),
        fail_threshold: 2,
        permanent_error: false,
    });
    let tracker_srv = Arc::clone(&tracker);
    let app = Application::configure()
        .with_env("APP_KEY", test_app_key())
        .with_env("QUEUE_CONNECTION", "database")
        .with_dbapi(DbapiConfig::sqlite_memory())
        .with_services(|services| {
            services.instance_as(tracker_srv);
        })
        .create();

    app.scope(async || {
        FlakySyncJob { id: 1 }
            .dispatch()
            .await
            .expect("dispatch flaky job");
    })
    .await;

    for _ in 0..25 {
        app.command("queue:work --stop-when-empty")
            .await
            .assert_successful();
        if tracker.succeeded.load(Ordering::SeqCst) == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(tracker.attempts.load(Ordering::SeqCst), 2);
    assert_eq!(tracker.succeeded.load(Ordering::SeqCst), 1);

    // Case 2: permanent failure does not retry even though max_attempts = 4.
    let perm_tracker = Arc::new(RetryTracker {
        attempts: AtomicUsize::new(0),
        succeeded: AtomicUsize::new(0),
        fail_threshold: 99,
        permanent_error: true,
    });
    let perm_srv = Arc::clone(&perm_tracker);
    let perm_app = Application::configure()
        .with_env("APP_KEY", test_app_key())
        .with_env("QUEUE_CONNECTION", "database")
        .with_dbapi(DbapiConfig::sqlite_memory())
        .with_services(|services| {
            services.instance_as(perm_srv);
        })
        .create();

    perm_app
        .scope(async || {
            FlakySyncJob { id: 2 }
                .dispatch()
                .await
                .expect("dispatch permanent job");
        })
        .await;

    perm_app
        .command("queue:work --stop-when-empty")
        .await
        .assert_successful();
    assert_eq!(perm_tracker.attempts.load(Ordering::SeqCst), 1);

    let pool = perm_app
        .resolve::<DbapiManager>()
        .await
        .default_pool()
        .expect("pool");
    let failed = DbapiFailedJobs::new(pool, "failed_jobs").expect("failed store");
    assert_eq!(failed.count().await.expect("failed count"), 1);
}

#[derive(Default)]
struct SharedJobCalls(AtomicUsize);

#[derive(Queueable)]
struct ProtectedJob {
    should_fail: bool,
}

#[job(name = "resilience_test.protected", tries = 5)]
impl ProtectedJob {
    fn middleware(&self) -> (BulkheadMiddleware, CircuitBreakerMiddleware) {
        let _ = self.should_fail;
        (
            BulkheadMiddleware::named("downstream", Duration::from_secs(10)),
            CircuitBreakerMiddleware::named("downstream", Duration::from_secs(30)),
        )
    }

    async fn handle(self, calls: Inject<SharedJobCalls>) -> laravel::Result<()> {
        tokio::task::yield_now().await;
        calls.0.fetch_add(1, Ordering::SeqCst);
        if self.should_fail {
            Err(laravel::Error::msg("downstream 503"))
        } else {
            Ok(())
        }
    }
}

#[tokio::test]
async fn circuit_breaker_and_bulkhead_middleware_protect_workers() {
    let breaker = CircuitBreaker::new(1, Duration::from_secs(60)).expect("breaker");
    let bulkhead = Bulkhead::new(1, 0);
    let registry = ResilienceRegistry::new()
        .with_breaker("downstream", breaker.clone())
        .with_bulkhead("downstream", bulkhead.clone());

    let app = Application::configure()
        .with_env("APP_KEY", test_app_key())
        .with_dbapi(DbapiConfig::sqlite_memory())
        .with_services(move |services| {
            services.instance(registry);
            services.instance(SharedJobCalls::default());
        })
        .create();

    let calls = app.resolve::<SharedJobCalls>().await;

    // 1) Hold the single bulkhead permit so BulkheadMiddleware immediately releases without calling handle.
    let permit = bulkhead.try_acquire().expect("acquire permit");
    app.job(ProtectedJob { should_fail: false })
        .await
        .assert_released_after(Duration::from_secs(10));
    assert_eq!(calls.0.load(Ordering::SeqCst), 0);
    drop(permit);

    // 2) Execute one failing attempt: invokes handler once and opens the circuit breaker.
    app.job(ProtectedJob { should_fail: true })
        .await
        .assert_failed();
    assert_eq!(calls.0.load(Ordering::SeqCst), 1);
    assert_eq!(breaker.state(), BreakerState::Open);

    // 3) Next attempt finds breaker open and releases cleanly without invoking handler.
    app.job(ProtectedJob { should_fail: false })
        .await
        .assert_released_after(Duration::from_secs(30));
    assert_eq!(calls.0.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn resilient_queue_driver_retries_transient_driver_errors() {
    struct FlakyDriver {
        failures: AtomicUsize,
    }
    struct DummyJob;

    impl ReservedJob for DummyJob {
        fn queue(&self) -> &'static str {
            "default"
        }
        fn payload(&self) -> &'static str {
            "{}"
        }
        fn attempts(&self) -> u32 {
            1
        }
        fn renew(&self) -> impl std::future::Future<Output = laravel::Result<Reservation>> + Send {
            std::future::ready(Ok(Reservation::Held))
        }
        fn delete(&self) -> impl std::future::Future<Output = laravel::Result<Reservation>> + Send {
            std::future::ready(Ok(Reservation::Held))
        }
        fn release(
            &self,
            _delay: Duration,
        ) -> impl std::future::Future<Output = laravel::Result<Reservation>> + Send {
            std::future::ready(Ok(Reservation::Held))
        }
    }

    impl Driver for FlakyDriver {
        type Job = DummyJob;

        fn push(
            &self,
            _queue: &str,
            _payload: String,
            _delay: Duration,
        ) -> impl std::future::Future<Output = laravel::Result<()>> + Send {
            if self.failures.fetch_add(1, Ordering::SeqCst) < 2 {
                return std::future::ready(Err(laravel::Error::msg("temporary connection reset")));
            }
            std::future::ready(Ok(()))
        }

        fn reserve(
            &self,
            _queues: &[String],
        ) -> impl std::future::Future<Output = laravel::Result<Option<Self::Job>>> + Send {
            std::future::ready(Ok(None))
        }

        fn clear(
            &self,
            _queue: &str,
        ) -> impl std::future::Future<Output = laravel::Result<u64>> + Send {
            std::future::ready(Ok(0))
        }

        fn sizes(
            &self,
            _queue: &str,
        ) -> impl std::future::Future<Output = laravel::Result<Option<QueueSizes>>> + Send {
            std::future::ready(Ok(Some(QueueSizes::default())))
        }
    }

    let policy = RetryPolicy::new(3, Delay::Fixed(Duration::from_millis(2))).expect("policy");
    let driver = ResilientQueueDriver::new(
        FlakyDriver {
            failures: AtomicUsize::new(0),
        },
        policy,
    )
    .retry_if(|err| err.to_string().contains("temporary"));

    driver
        .push("default", "{}".to_owned(), Duration::ZERO)
        .await
        .expect("push succeeds on 3rd attempt");
}

#[tokio::test]
async fn schedule_call_resilient_retries_transient_failures_to_success() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_task = Arc::clone(&attempts);
    let policy = RetryPolicy::new(
        3,
        Delay::JitteredExponential {
            base: Duration::from_millis(5),
            max: Duration::from_millis(15),
        },
    )
    .expect("valid policy");
    let config = ResilientScheduleConfig::new(policy).with_classifier(|err| {
        if err.to_string().contains("transient") {
            ErrorClass::Transient
        } else {
            ErrorClass::Permanent
        }
    });

    let app = Application::configure()
        .with_env("APP_KEY", test_app_key())
        .with_env("CACHE_STORE", "database")
        .with_dbapi(DbapiConfig::sqlite_memory())
        .with_schedule(move |schedule, _| {
            schedule.use_cache("database");
            schedule
                .call_with_resilience("resilient:sync", config.clone(), move || {
                    let attempts = Arc::clone(&attempts_task);
                    async move {
                        let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                        if n < 3 {
                            return Err(laravel::Error::msg("transient socket reset"));
                        }
                        Ok(())
                    }
                })
                .every_minute()
                .without_overlapping();
        })
        .create();

    app.command("schedule:run").await.assert_successful();
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
}
