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
    ErrorClass, HttpRetryConfig, ResilienceRegistry, ResilienceServiceProvider,
    ResilientHttpClient, ResilientQueueDriver, ResilientScheduleConfig, ResilientScheduleExt as _,
    RetryBackoffMiddleware, RetryPolicy,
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
            Delay::decorrelated_jitter(Duration::from_millis(5), Duration::from_millis(20)),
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

#[derive(Queueable)]
struct OrderedRetryBreakerJob {
    should_fail: bool,
}

#[job(name = "resilience_test.ordered_retry_breaker", tries = 5)]
impl OrderedRetryBreakerJob {
    fn middleware(
        &self,
    ) -> (
        BulkheadMiddleware,
        RetryBackoffMiddleware,
        CircuitBreakerMiddleware,
    ) {
        let _ = self.should_fail;
        (
            BulkheadMiddleware::named("ordered", Duration::from_secs(10)),
            RetryBackoffMiddleware::new(3, Delay::fixed(Duration::from_secs(5))),
            CircuitBreakerMiddleware::named("ordered", Duration::from_secs(30)),
        )
    }

    async fn handle(self) -> laravel::Result<()> {
        tokio::task::yield_now().await;
        if self.should_fail {
            Err(laravel::Error::msg("downstream 503"))
        } else {
            Ok(())
        }
    }
}

#[tokio::test]
async fn circuit_breaker_inside_retry_backoff_middleware_counts_failures_correctly() {
    let breaker = CircuitBreaker::new(1, Duration::from_secs(60)).expect("breaker");
    let bulkhead = Bulkhead::new(4, 0);
    let registry = ResilienceRegistry::new()
        .with_breaker("ordered", breaker.clone())
        .with_bulkhead("ordered", bulkhead);

    let app = Application::configure()
        .with_env("APP_KEY", test_app_key())
        .with_dbapi(DbapiConfig::sqlite_memory())
        .with_services(move |services| {
            services.instance(registry);
        })
        .create();

    app.job(OrderedRetryBreakerJob { should_fail: true })
        .await
        .assert_released_after(Duration::from_secs(5));
    assert_eq!(breaker.state(), BreakerState::Open);
}

#[derive(Debug)]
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

#[derive(Default)]
struct RecordingQueueDriver {
    push_calls: AtomicUsize,
    bulk_calls: AtomicUsize,
    clear_calls: AtomicUsize,
    reserve_calls: AtomicUsize,
    sizes_calls: AtomicUsize,
    stored_jobs: std::sync::Mutex<Vec<String>>,
    fail_push_until: usize,
    fail_bulk_after_prefix: bool,
    fail_clear_after_delete: bool,
    fail_reserve: bool,
    fail_sizes_until: usize,
}

impl Driver for RecordingQueueDriver {
    type Job = DummyJob;

    fn push(
        &self,
        _queue: &str,
        payload: String,
        _delay: Duration,
    ) -> impl std::future::Future<Output = laravel::Result<()>> + Send {
        let call = self.push_calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call <= self.fail_push_until {
            return std::future::ready(Err(laravel::Error::msg("lost push ack")));
        }
        self.stored_jobs.lock().unwrap().push(payload);
        std::future::ready(Ok(()))
    }

    fn reserve(
        &self,
        _queues: &[String],
    ) -> impl std::future::Future<Output = laravel::Result<Option<Self::Job>>> + Send {
        self.reserve_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_reserve {
            return std::future::ready(Err(laravel::Error::msg("temporary reserve failure")));
        }
        std::future::ready(Ok(None))
    }

    fn clear(
        &self,
        _queue: &str,
    ) -> impl std::future::Future<Output = laravel::Result<u64>> + Send {
        self.clear_calls.fetch_add(1, Ordering::SeqCst);
        let mut jobs = self.stored_jobs.lock().unwrap();
        let cleared = u64::try_from(jobs.len()).unwrap_or(u64::MAX);
        jobs.clear();
        if self.fail_clear_after_delete {
            // Simulate a newly arriving job right after backend delete before ACK loss.
            jobs.push("new-arrival".to_owned());
            return std::future::ready(Err(laravel::Error::msg("lost clear ack")));
        }
        std::future::ready(Ok(cleared))
    }

    fn bulk(
        &self,
        _queue: &str,
        payloads: Vec<String>,
    ) -> impl std::future::Future<Output = laravel::Result<()>> + Send {
        self.bulk_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_bulk_after_prefix {
            if let Some(first) = payloads.into_iter().next() {
                self.stored_jobs.lock().unwrap().push(first);
            }
            return std::future::ready(Err(laravel::Error::msg(
                "temporary bulk error after first commit",
            )));
        }
        self.stored_jobs.lock().unwrap().extend(payloads);
        std::future::ready(Ok(()))
    }

    fn sizes(
        &self,
        _queue: &str,
    ) -> impl std::future::Future<Output = laravel::Result<Option<QueueSizes>>> + Send {
        let call = self.sizes_calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call <= self.fail_sizes_until {
            return std::future::ready(Err(laravel::Error::msg("temporary read reset")));
        }
        std::future::ready(Ok(Some(QueueSizes::default())))
    }
}

#[derive(Clone, Default)]
struct SharedRecordingDriver(Arc<RecordingQueueDriver>);

impl Driver for SharedRecordingDriver {
    type Job = DummyJob;

    fn push(
        &self,
        queue: &str,
        payload: String,
        delay: Duration,
    ) -> impl std::future::Future<Output = laravel::Result<()>> + Send {
        self.0.push(queue, payload, delay)
    }

    fn reserve(
        &self,
        queues: &[String],
    ) -> impl std::future::Future<Output = laravel::Result<Option<Self::Job>>> + Send {
        self.0.reserve(queues)
    }

    fn clear(&self, queue: &str) -> impl std::future::Future<Output = laravel::Result<u64>> + Send {
        self.0.clear(queue)
    }

    fn bulk(
        &self,
        queue: &str,
        payloads: Vec<String>,
    ) -> impl std::future::Future<Output = laravel::Result<()>> + Send {
        self.0.bulk(queue, payloads)
    }

    fn sizes(
        &self,
        queue: &str,
    ) -> impl std::future::Future<Output = laravel::Result<Option<QueueSizes>>> + Send {
        self.0.sizes(queue)
    }
}

#[tokio::test]
async fn resilient_queue_driver_retries_safe_reads_only_by_default_and_gates_writes() {
    let policy = RetryPolicy::new(3, Delay::fixed(Duration::from_millis(2))).expect("policy");

    // 1. Default mode: retries `sizes` (safe read), forwards mutations once.
    let inner = Arc::new(RecordingQueueDriver {
        fail_push_until: 5,
        fail_bulk_after_prefix: true,
        fail_clear_after_delete: true,
        fail_reserve: true,
        fail_sizes_until: 2,
        ..RecordingQueueDriver::default()
    });
    inner
        .stored_jobs
        .lock()
        .unwrap()
        .push("preexisting".to_owned());

    let driver = ResilientQueueDriver::new(SharedRecordingDriver(Arc::clone(&inner)), policy)
        .retry_if(|err| err.to_string().contains("temporary") || err.to_string().contains("lost"));

    // Read-only `sizes` retries until 3rd attempt succeeds.
    assert!(driver.sizes("default").await.unwrap().is_some());
    assert_eq!(inner.sizes_calls.load(Ordering::SeqCst), 3);

    // `push`, `bulk`, `clear`, and `reserve` each execute once and return their original error.
    let push_err = driver
        .push("default", "job-a".to_owned(), Duration::ZERO)
        .await
        .unwrap_err();
    assert!(push_err.to_string().contains("lost push ack"));
    assert_eq!(inner.push_calls.load(Ordering::SeqCst), 1);

    let bulk_err = driver
        .bulk("default", vec!["batch-1".to_owned(), "batch-2".to_owned()])
        .await
        .unwrap_err();
    assert!(bulk_err.to_string().contains("temporary bulk error"));
    assert_eq!(inner.bulk_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        *inner.stored_jobs.lock().unwrap(),
        vec!["preexisting".to_owned(), "batch-1".to_owned()]
    );

    let clear_err = driver.clear("default").await.unwrap_err();
    assert!(clear_err.to_string().contains("lost clear ack"));
    assert_eq!(inner.clear_calls.load(Ordering::SeqCst), 1);
    // The job that arrived after clear was NOT deleted by a blind second retry!
    assert_eq!(
        *inner.stored_jobs.lock().unwrap(),
        vec!["new-arrival".to_owned()]
    );

    let reserve_err = driver.reserve(&["default".to_owned()]).await.unwrap_err();
    assert!(reserve_err.to_string().contains("temporary reserve"));
    assert_eq!(inner.reserve_calls.load(Ordering::SeqCst), 1);

    // 2. Explicit opt-in retries `push` when `allow_non_idempotent_writes(true)`.
    let opt_in_inner = Arc::new(RecordingQueueDriver {
        fail_push_until: 2,
        ..RecordingQueueDriver::default()
    });
    let opt_in =
        ResilientQueueDriver::new(SharedRecordingDriver(Arc::clone(&opt_in_inner)), policy)
            .allow_non_idempotent_writes(true)
            .retry_if(|err| err.to_string().contains("lost"));
    opt_in
        .push("default", "opt-in-job".to_owned(), Duration::ZERO)
        .await
        .expect("opted-in push succeeds on 3rd attempt");
    assert_eq!(opt_in_inner.push_calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn schedule_call_resilient_retries_transient_failures_to_success() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_task = Arc::clone(&attempts);
    let policy = RetryPolicy::new(
        3,
        Delay::decorrelated_jitter(Duration::from_millis(5), Duration::from_millis(15)),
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

#[tokio::test]
async fn service_provider_and_laravel_reqwest_types_are_interchangeable() {
    // Ensure a standalone ResilientHttpClient installs the ring crypto provider cleanly before a
    // caller constructs a raw laravel::http::client::reqwest::Client.
    let _standalone = ResilientHttpClient::new(HttpRetryConfig::default())
        .expect("standalone ResilientHttpClient installs crypto provider");

    let custom_reqwest: laravel::http::client::reqwest::Client =
        laravel::http::client::reqwest::Client::builder()
            .redirect(laravel::http::client::reqwest::redirect::Policy::none())
            .retry(laravel::http::client::reqwest::retry::never())
            .build()
            .expect("laravel re-exported reqwest client");

    let provider = ResilienceServiceProvider::new(HttpRetryConfig {
        max_attempts: 2,
        redirect_limit: Some(0),
        ..HttpRetryConfig::default()
    })
    .with_client(custom_reqwest);

    let app = Application::configure()
        .with_env("APP_KEY", test_app_key())
        .with_providers(|providers| {
            providers.add(provider);
        })
        .create();

    let resolved = app.resolve::<ResilientHttpClient>().await;
    let built_req: laravel::http::client::reqwest::Request = resolved
        .inner()
        .get("http://127.0.0.1:9/health")
        .build()
        .expect("interchangeable reqwest Request");
    assert_eq!(built_req.method(), laravel::http::Method::GET);

    // Also verify `with_client_builder` through `ResilienceServiceProvider`.
    let builder_app = Application::configure()
        .with_env("APP_KEY", test_app_key())
        .with_providers(|providers| {
            providers.add(
                ResilienceServiceProvider::new(HttpRetryConfig {
                    redirect_limit: Some(0),
                    ..HttpRetryConfig::default()
                })
                .with_client_builder(|b| b.user_agent("vaelx-test/0.1")),
            );
        })
        .create();
    let builder_resolved = builder_app.resolve::<ResilientHttpClient>().await;
    let built_req2: laravel::http::client::reqwest::Request = builder_resolved
        .inner()
        .get("http://127.0.0.1:9/health")
        .build()
        .expect("with_client_builder reqwest Request");
    assert_eq!(built_req2.method(), laravel::http::Method::GET);
}
