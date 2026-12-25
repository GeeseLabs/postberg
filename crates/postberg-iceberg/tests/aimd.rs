// Copyright 2026 Yu Lei <leiysky@outlook.com>
//
// Licensed under the Goose Community License 1.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License in the LICENSE file at the
// root of this repository.
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashMap;
use std::io::BufRead;
use std::io::BufReader;
use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use postberg_iceberg::AimdClock;
use postberg_iceberg::AimdConfig;
use postberg_iceberg::AimdError;
use postberg_iceberg::AwsCredentials;
use postberg_iceberg::IcebergCatalog;
use postberg_iceberg::IcebergError;
use postberg_iceberg::MemoryStore;
use postberg_iceberg::PermitPool;
use postberg_iceberg::RequestSemantics;
use postberg_iceberg::RestCatalog;
use postberg_iceberg::Result;
use postberg_iceberg::S3AimdLimiter;
use postberg_iceberg::S3Session;
use postberg_iceberg::S3Store;
use postberg_iceberg::Store;
use serde_json::json;

struct ManualClock {
    base: Instant,
    offset_ms: AtomicU64,
}

impl ManualClock {
    fn new() -> Self {
        Self {
            base: Instant::now(),
            offset_ms: AtomicU64::new(0),
        }
    }

    fn advance(&self, delta: Duration) {
        self.offset_ms
            .fetch_add(delta.as_millis() as u64, Ordering::SeqCst);
    }
}

impl AimdClock for ManualClock {
    fn now(&self) -> Instant {
        self.base + Duration::from_millis(self.offset_ms.load(Ordering::SeqCst))
    }
}

#[derive(Debug)]
struct MockRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
}

struct MockResponse {
    status: u16,
    reason: &'static str,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl MockResponse {
    fn new(status: u16, reason: &'static str, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            reason,
            headers: Vec::new(),
            body: body.into(),
        }
    }

    fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

struct MockHttpServer {
    addr: String,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockHttpServer {
    fn start(handler: impl Fn(MockRequest) -> MockResponse + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = format!("http://{}", listener.local_addr().expect("local_addr"));
        listener
            .set_nonblocking(true)
            .expect("set listener nonblocking");
        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = Arc::clone(&stop);
        let handler = Arc::new(handler);
        let handle = thread::spawn(move || {
            let mut workers = Vec::new();
            while !stop_flag.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let handler = Arc::clone(&handler);
                        workers.push(thread::spawn(move || {
                            handle_connection(stream, handler.as_ref());
                        }));
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => break,
                }
            }
            for worker in workers {
                let _ = worker.join();
            }
        });
        Self {
            addr,
            stop,
            handle: Some(handle),
        }
    }

    fn endpoint(&self) -> &str {
        &self.addr
    }
}

impl Drop for MockHttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn handle_connection(
    mut stream: TcpStream,
    handler: &(dyn Fn(MockRequest) -> MockResponse + Send + Sync),
) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    let mut reader = BufReader::new(match stream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    });
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
        return;
    }
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let path = parts.next().unwrap_or_default().to_string();
    let mut headers = HashMap::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            break;
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let content_len = headers
        .get("content-length")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body = vec![0u8; content_len];
    if content_len > 0 && reader.read_exact(&mut body).is_err() {
        return;
    }
    let response = handler(MockRequest {
        method,
        path,
        headers,
    });
    let mut head = format!(
        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
        response.status,
        response.reason,
        response.body.len()
    );
    for (k, v) in response.headers {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    let _ = stream.write_all(head.as_bytes());
    let _ = stream.write_all(&response.body);
    let _ = stream.flush();
}

fn test_session(endpoint: &str, access_key: &str, expiration_ms: Option<i64>) -> S3Session {
    S3Session {
        endpoint: Some(endpoint.to_string()),
        region: "us-east-1".into(),
        credentials: AwsCredentials {
            access_key_id: access_key.into(),
            secret_access_key: "secret".into(),
            session_token: None,
            expiration_ms,
        },
    }
}

#[test]
fn throttle_halves_future_admissions_to_floor_two_without_revoking_held_permits() -> Result<()> {
    let clock = Arc::new(ManualClock::new());
    let limiter = S3AimdLimiter::with_clock(
        AimdConfig {
            data_initial_limit: 8,
            data_min_limit: 2,
            control_initial_limit: 4,
            control_min_limit: 2,
            ..AimdConfig::default()
        },
        clock,
    );

    // Hold 6 concurrent DataPut permits.
    let mut held = Vec::new();
    for _ in 0..6 {
        held.push(
            limiter
                .try_acquire(PermitPool::DataPut)
                .expect("within initial limit 8"),
        );
    }
    assert_eq!(limiter.snapshot(PermitPool::DataPut).in_flight, 6);
    assert_eq!(limiter.snapshot(PermitPool::DataPut).limit, 8);

    // First throttle halves 8 -> 4 for future admissions only; the other 5 stay held.
    let p1 = held.pop().unwrap();
    let backoff = p1.record_throttle(0, None);
    assert!(backoff > Duration::ZERO);
    let snap = limiter.snapshot(PermitPool::DataPut);
    assert_eq!(snap.limit, 4);
    assert_eq!(snap.in_flight, 5);
    assert_eq!(snap.throttle_events, 1);
    assert!(
        limiter.try_acquire(PermitPool::DataPut).is_none(),
        "new admissions must respect halved limit while in_flight > limit"
    );

    // Control pool is completely independent.
    let ctrl = limiter
        .try_acquire(PermitPool::Control)
        .expect("Control pool unaffected by DataPut throttle");
    assert_eq!(limiter.snapshot(PermitPool::Control).limit, 4);
    ctrl.record_success();

    // Second throttle halves 4 -> 2; third stays at floor 2.
    let _ = held.pop().unwrap().record_throttle(1, None);
    assert_eq!(limiter.snapshot(PermitPool::DataPut).limit, 2);
    let _ = held.pop().unwrap().record_throttle(2, None);
    let snap = limiter.snapshot(PermitPool::DataPut);
    assert_eq!(snap.limit, 2);
    assert_eq!(snap.in_flight, 3);

    // Releasing remaining held permits drops in_flight below floor 2.
    drop(held);
    assert_eq!(limiter.snapshot(PermitPool::DataPut).in_flight, 0);

    // Floor 2 admits exactly 2 concurrent requests.
    let a = limiter.try_acquire(PermitPool::DataPut).expect("slot 1");
    let b = limiter.try_acquire(PermitPool::DataPut).expect("slot 2");
    assert!(limiter.try_acquire(PermitPool::DataPut).is_none());
    a.release();
    b.release();
    Ok(())
}

#[test]
fn deterministic_30s_throttle_free_recovery_steps_plus_one_to_initial_limit() -> Result<()> {
    let clock = Arc::new(ManualClock::new());
    let limiter = S3AimdLimiter::with_clock(
        AimdConfig {
            data_initial_limit: 8,
            data_min_limit: 2,
            recovery_interval: Duration::from_secs(30),
            ..AimdConfig::default()
        },
        clock.clone(),
    );

    // Halve 8 -> 4 -> 2.
    let _ = limiter
        .try_acquire(PermitPool::DataPut)
        .unwrap()
        .record_throttle(0, None);
    let _ = limiter
        .try_acquire(PermitPool::DataPut)
        .unwrap()
        .record_throttle(0, None);
    assert_eq!(limiter.snapshot(PermitPool::DataPut).limit, 2);

    // 29.999s is not enough.
    clock.advance(Duration::from_millis(29_999));
    limiter
        .try_acquire(PermitPool::DataPut)
        .unwrap()
        .record_success();
    assert_eq!(limiter.snapshot(PermitPool::DataPut).limit, 2);

    // Crossing 30s recovers +1 (2 -> 3), and an immediate second success does not double-step.
    clock.advance(Duration::from_millis(1));
    limiter
        .try_acquire(PermitPool::DataPut)
        .unwrap()
        .record_success();
    assert_eq!(limiter.snapshot(PermitPool::DataPut).limit, 3);
    limiter
        .try_acquire(PermitPool::DataPut)
        .unwrap()
        .record_success();
    assert_eq!(limiter.snapshot(PermitPool::DataPut).limit, 3);

    // A throttle resets the 30s window and halves 3 -> 2.
    clock.advance(Duration::from_secs(15));
    let _ = limiter
        .try_acquire(PermitPool::DataPut)
        .unwrap()
        .record_throttle(0, None);
    assert_eq!(limiter.snapshot(PermitPool::DataPut).limit, 2);

    clock.advance(Duration::from_secs(20));
    limiter
        .try_acquire(PermitPool::DataPut)
        .unwrap()
        .record_success();
    assert_eq!(limiter.snapshot(PermitPool::DataPut).limit, 2);

    // Recover step-by-step from 2 -> 8 (initial limit).
    clock.advance(Duration::from_secs(10));
    limiter
        .try_acquire(PermitPool::DataPut)
        .unwrap()
        .record_success();
    assert_eq!(limiter.snapshot(PermitPool::DataPut).limit, 3);

    for expected in 4..=8 {
        clock.advance(Duration::from_secs(30));
        limiter
            .try_acquire(PermitPool::DataPut)
            .unwrap()
            .record_success();
        assert_eq!(limiter.snapshot(PermitPool::DataPut).limit, expected);
    }

    // Never exceeds initial_limit.
    let recoveries_at_cap = limiter.snapshot(PermitPool::DataPut).recovery_events;
    clock.advance(Duration::from_secs(60));
    limiter
        .try_acquire(PermitPool::DataPut)
        .unwrap()
        .record_success();
    let final_snap = limiter.snapshot(PermitPool::DataPut);
    assert_eq!(final_snap.limit, 8);
    assert_eq!(final_snap.recovery_events, recoveries_at_cap);
    Ok(())
}

#[test]
fn permit_wait_times_out_at_strict_deadline() {
    let limiter = S3AimdLimiter::new(AimdConfig {
        data_initial_limit: 2,
        data_min_limit: 2,
        request_deadline: Duration::from_millis(40),
        ..AimdConfig::default()
    });
    let _p1 = limiter.try_acquire(PermitPool::DataPut).unwrap();
    let _p2 = limiter.try_acquire(PermitPool::DataPut).unwrap();

    let start = Instant::now();
    let err = limiter
        .acquire(PermitPool::DataPut, RequestSemantics::Idempotent)
        .err()
        .expect("should time out waiting for saturated DataPut pool");
    assert!(start.elapsed() < Duration::from_secs(1));
    assert!(matches!(
        postberg_iceberg::find_aimd_error(&err),
        Some(AimdError::DeadlineExceeded {
            pool: PermitPool::DataPut,
            semantics: RequestSemantics::Idempotent,
            ..
        })
    ));
    assert_eq!(limiter.snapshot(PermitPool::DataPut).timeout_events, 1);

    // Control pool stays available.
    let ctrl = limiter
        .acquire(PermitPool::Control, RequestSemantics::Idempotent)
        .expect("Control pool should not be blocked by DataPut saturation");
    ctrl.record_success();
}

#[test]
fn all_permits_throttled_simultaneously_releases_before_backoff_zero_deadlock() -> Result<()> {
    let first_wave = Arc::new(Barrier::new(4));
    let total_calls = Arc::new(AtomicUsize::new(0));
    let retry_in_flight = Arc::new(AtomicUsize::new(0));
    let retry_peak = Arc::new(AtomicUsize::new(0));

    let first_wave_srv = Arc::clone(&first_wave);
    let total_calls_srv = Arc::clone(&total_calls);
    let retry_in_flight_srv = Arc::clone(&retry_in_flight);
    let retry_peak_srv = Arc::clone(&retry_peak);

    let server = MockHttpServer::start(move |_req| {
        let n = total_calls_srv.fetch_add(1, Ordering::SeqCst);
        if n < 4 {
            // Hold all 4 initial concurrent requests until every permit is occupied,
            // then return 503/429 simultaneously to all 4 holders.
            first_wave_srv.wait();
            let status = if n.is_multiple_of(2) { 503 } else { 429 };
            return MockResponse::new(status, "Throttled", b"slow down".to_vec());
        }
        let active = retry_in_flight_srv.fetch_add(1, Ordering::SeqCst) + 1;
        retry_peak_srv.fetch_max(active, Ordering::SeqCst);
        thread::sleep(Duration::from_millis(20));
        retry_in_flight_srv.fetch_sub(1, Ordering::SeqCst);
        MockResponse::new(200, "OK", Vec::new()).with_header("ETag", "\"ok\"")
    });

    let limiter = Arc::new(S3AimdLimiter::new(AimdConfig {
        data_initial_limit: 4,
        data_min_limit: 2,
        initial_backoff: Duration::from_millis(15),
        max_backoff: Duration::from_millis(50),
        request_deadline: Duration::from_secs(5),
        max_idempotent_retries: 4,
        ..AimdConfig::default()
    }));

    let store = S3Store::with_refresh(
        "s3://bucket/table",
        test_session(server.endpoint(), "ak", None),
        || exn::bail!(IcebergError::new("unexpected refresh")),
    )?
    .with_aimd(Arc::clone(&limiter));

    let mut handles = Vec::new();
    for i in 0..4 {
        let store = store.clone();
        handles.push(thread::spawn(move || {
            store.put(
                &format!("s3://bucket/table/data-{i}.parquet"),
                vec![i as u8; 32],
            )
        }));
    }
    for handle in handles {
        handle.join().expect("worker panic")?;
    }

    let snap = limiter.snapshot(PermitPool::DataPut);
    assert_eq!(snap.in_flight, 0);
    assert_eq!(snap.limit, 2, "4 simultaneous throttles halve 4 -> 2 floor");
    assert_eq!(snap.throttle_events, 4);
    assert_eq!(total_calls.load(Ordering::SeqCst), 8);
    assert!(
        retry_peak.load(Ordering::SeqCst) <= 2,
        "retry wave concurrency must stay within halved floor 2, saw {}",
        retry_peak.load(Ordering::SeqCst)
    );
    Ok(())
}

#[test]
fn control_pool_proceeds_when_data_put_pool_is_saturated_and_throttled() -> Result<()> {
    let (data_arrived_tx, data_arrived_rx) = mpsc::channel();
    let (release_data_tx, release_data_rx) = mpsc::channel();
    let release_data_rx = Arc::new(Mutex::new(release_data_rx));
    let data_arrived_tx = Mutex::new(data_arrived_tx);

    let server = MockHttpServer::start(move |req| {
        if req.path.contains("/data-") {
            let _ = data_arrived_tx.lock().unwrap().send(());
            let _ = release_data_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5));
            return MockResponse::new(200, "OK", Vec::new()).with_header("ETag", "\"data\"");
        }
        if req.path.contains("/checkpoint/root.json") {
            return match req.method.as_str() {
                "PUT" => {
                    assert!(
                        req.headers.contains_key("if-none-match")
                            || req.headers.contains_key("if-match"),
                        "checkpoint CAS PUT must carry conditional header"
                    );
                    MockResponse::new(200, "OK", Vec::new()).with_header("ETag", "\"v1\"")
                }
                "GET" => MockResponse::new(200, "OK", b"{}".to_vec()).with_header("ETag", "\"v1\""),
                _ => MockResponse::new(405, "Method Not Allowed", Vec::new()),
            };
        }
        if req.path.contains("/control-nested") {
            return MockResponse::new(200, "OK", Vec::new()).with_header("ETag", "\"ctrl\"");
        }
        if req.path.ends_with("/tables/events") && req.method == "GET" {
            let body = serde_json::to_vec(&json!({
                "metadata": {
                    "format-version": 2,
                    "table-uuid": "u1"
                }
            }))
            .unwrap();
            return MockResponse::new(200, "OK", body);
        }
        MockResponse::new(404, "Not Found", Vec::new())
    });

    let limiter = Arc::new(S3AimdLimiter::new(AimdConfig {
        data_initial_limit: 2,
        data_min_limit: 2,
        control_initial_limit: 4,
        control_min_limit: 2,
        request_deadline: Duration::from_secs(5),
        ..AimdConfig::default()
    }));

    let endpoint = server.endpoint().to_string();
    let refresh_count = Arc::new(AtomicUsize::new(0));
    let refresh_count_cb = Arc::clone(&refresh_count);
    let endpoint_cb = endpoint.clone();

    let store = S3Store::with_refresh(
        "s3://bucket/table",
        test_session(&endpoint, "ak-initial", None),
        || exn::bail!(IcebergError::new("unexpected refresh")),
    )?
    .with_aimd(Arc::clone(&limiter));

    // Separate store instance sharing the same limiter, configured with already-expiring
    // credentials to verify credential refresh uses Control while DataPut is 100% full.
    let refresh_store = S3Store::with_refresh(
        "s3://bucket/table",
        test_session(&endpoint, "ak-expired", Some(0)),
        move || {
            refresh_count_cb.fetch_add(1, Ordering::SeqCst);
            Ok(test_session(&endpoint_cb, "ak-fresh", None))
        },
    )?
    .with_aimd(Arc::clone(&limiter));

    let catalog = RestCatalog::new(
        Arc::new(MemoryStore::default()),
        format!("{endpoint}/tables"),
        "events".into(),
        None,
    )
    .with_aimd(Arc::clone(&limiter));

    // Saturate all DataPut permits (2/2 in flight).
    let mut data_workers = Vec::new();
    for i in 0..2 {
        let store = store.clone();
        data_workers.push(thread::spawn(move || {
            store.put(
                &format!("s3://bucket/table/data-{i}.parquet"),
                vec![1, 2, 3],
            )
        }));
    }
    data_arrived_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("first data PUT arrived");
    data_arrived_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("second data PUT arrived");

    assert_eq!(limiter.snapshot(PermitPool::DataPut).in_flight, 2);
    assert!(limiter.try_acquire(PermitPool::DataPut).is_none());

    // While DataPut is completely blocked, every Control path proceeds immediately:
    // 1. Checkpoint CAS (put_if_none_match, get_with_etag, put_if_match)
    let root = "s3://bucket/table/checkpoint/root.json";
    let tag1 = store.put_if_none_match(root, b"{}".to_vec())?;
    assert_eq!(tag1, "\"v1\"");
    let (bytes, tag_read) = store.get_with_etag(root, 4096)?.unwrap();
    assert_eq!(bytes.as_ref(), b"{}");
    assert_eq!(tag_read, "\"v1\"");
    let tag2 = store.put_if_match(root, b"{}".to_vec(), &tag1)?;
    assert_eq!(tag2, "\"v1\"");

    // 2. Nested/control PUT + credential refresh on expiring session
    refresh_store.put_control("s3://bucket/table/control-nested", b"meta".to_vec())?;
    assert_eq!(refresh_count.load(Ordering::SeqCst), 1);

    // 3. Iceberg REST Catalog metadata control call
    let meta = catalog.metadata()?;
    assert_eq!(meta["table-uuid"], "u1");

    // Unblock both DataPut workers and verify clean drain.
    let _ = release_data_tx.send(());
    let _ = release_data_tx.send(());
    for w in data_workers {
        w.join().expect("data worker panic")?;
    }
    assert_eq!(limiter.snapshot(PermitPool::DataPut).in_flight, 0);
    assert_eq!(limiter.snapshot(PermitPool::Control).in_flight, 0);
    Ok(())
}

#[test]
fn s3_403_releases_data_permit_before_refreshing_credentials_on_control_pool() -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_srv = Arc::clone(&calls);
    let server = MockHttpServer::start(move |_req| {
        if calls_srv.fetch_add(1, Ordering::SeqCst) == 0 {
            MockResponse::new(403, "Forbidden", b"expired".to_vec())
        } else {
            MockResponse::new(200, "OK", Vec::new()).with_header("ETag", "\"refreshed\"")
        }
    });

    let limiter = Arc::new(S3AimdLimiter::new(AimdConfig {
        data_initial_limit: 2,
        data_min_limit: 2,
        control_initial_limit: 2,
        control_min_limit: 2,
        request_deadline: Duration::from_secs(5),
        ..AimdConfig::default()
    }));

    let endpoint = server.endpoint().to_string();
    let limiter_cb = Arc::clone(&limiter);
    let saw_released_data_and_held_control = Arc::new(AtomicBool::new(false));
    let saw_flag = Arc::clone(&saw_released_data_and_held_control);

    let store = S3Store::with_refresh(
        "s3://bucket/table",
        test_session(&endpoint, "ak-old", None),
        move || {
            let data_snap = limiter_cb.snapshot(PermitPool::DataPut);
            let ctrl_snap = limiter_cb.snapshot(PermitPool::Control);
            if data_snap.in_flight == 0 && ctrl_snap.in_flight == 1 {
                saw_flag.store(true, Ordering::SeqCst);
            }
            Ok(test_session(&endpoint, "ak-new", None))
        },
    )?
    .with_aimd(Arc::clone(&limiter));

    store.put("s3://bucket/table/obj.parquet", vec![7; 16])?;
    assert!(
        saw_released_data_and_held_control.load(Ordering::SeqCst),
        "403 refresh must release DataPut permit first and acquire Control permit"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(limiter.snapshot(PermitPool::DataPut).in_flight, 0);
    assert_eq!(limiter.snapshot(PermitPool::Control).in_flight, 0);
    Ok(())
}

#[test]
fn single_request_deadline_fails_promptly_for_hung_s3_and_catalog() -> Result<()> {
    let (done_tx, done_rx) = mpsc::channel::<()>();
    let done_rx = Arc::new(Mutex::new(done_rx));
    let catalog_posts = Arc::new(AtomicUsize::new(0));
    let catalog_posts_srv = Arc::clone(&catalog_posts);

    let server = MockHttpServer::start(move |req| {
        if req.path.ends_with("/tables/events") && req.method == "POST" {
            catalog_posts_srv.fetch_add(1, Ordering::SeqCst);
        }
        // Stall longer than request_deadline, unblocking early when test finishes.
        let _ = done_rx
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_millis(800));
        MockResponse::new(200, "OK", Vec::new())
    });

    let limiter = Arc::new(S3AimdLimiter::new(AimdConfig {
        request_deadline: Duration::from_millis(120),
        initial_backoff: Duration::from_millis(10),
        ..AimdConfig::default()
    }));

    let store = S3Store::with_refresh(
        "s3://bucket/table",
        test_session(server.endpoint(), "ak", None),
        || exn::bail!(IcebergError::new("unexpected refresh")),
    )?
    .with_aimd(Arc::clone(&limiter));

    let catalog = RestCatalog::new(
        Arc::new(MemoryStore::default()),
        format!("{}/tables", server.endpoint()),
        "events".into(),
        None,
    )
    .with_aimd(Arc::clone(&limiter));

    // 1. Hung DataPut fails promptly with DeadlineExceeded.
    let start = Instant::now();
    let err = store
        .put("s3://bucket/table/slow.parquet", vec![0; 8])
        .unwrap_err();
    assert!(postberg_iceberg::find_error::<reqwest::Error>(&err).is_some());
    assert!(start.elapsed() < Duration::from_secs(1));
    assert!(matches!(
        postberg_iceberg::find_aimd_error(&err),
        Some(AimdError::DeadlineExceeded {
            pool: PermitPool::DataPut,
            semantics: RequestSemantics::Idempotent,
            ..
        })
    ));
    assert_eq!(limiter.snapshot(PermitPool::DataPut).in_flight, 0);

    // 2. Hung conditional CAS fails promptly with DeadlineExceeded (UnknownOutcome).
    let start = Instant::now();
    let err = store
        .put_if_match("s3://bucket/table/root.json", vec![1], "\"v0\"")
        .unwrap_err();
    assert!(start.elapsed() < Duration::from_secs(1));
    assert!(matches!(
        postberg_iceberg::find_aimd_error(&err),
        Some(AimdError::DeadlineExceeded {
            pool: PermitPool::Control,
            semantics: RequestSemantics::UnknownOutcome,
            ..
        })
    ));

    // 3. Hung catalog commit POST fails promptly without blind retry.
    let start = Instant::now();
    let err = catalog.submit(&json!({"updates": []})).unwrap_err();
    assert!(start.elapsed() < Duration::from_secs(1));
    assert!(matches!(
        postberg_iceberg::find_aimd_error(&err),
        Some(AimdError::DeadlineExceeded {
            pool: PermitPool::Control,
            semantics: RequestSemantics::UnknownOutcome,
            ..
        })
    ));
    assert_eq!(catalog_posts.load(Ordering::SeqCst), 1);
    assert_eq!(limiter.snapshot(PermitPool::Control).in_flight, 0);

    drop(done_tx);
    Ok(())
}

#[test]
fn separates_idempotent_retries_from_unknown_outcome_cas_and_catalog_commit() -> Result<()> {
    let data_put_calls = Arc::new(AtomicUsize::new(0));
    let cas_match_calls = Arc::new(AtomicUsize::new(0));
    let cas_create_calls = Arc::new(AtomicUsize::new(0));
    let catalog_get_calls = Arc::new(AtomicUsize::new(0));
    let catalog_post_calls = Arc::new(AtomicUsize::new(0));

    let dp = Arc::clone(&data_put_calls);
    let cm = Arc::clone(&cas_match_calls);
    let cc = Arc::clone(&cas_create_calls);
    let cg = Arc::clone(&catalog_get_calls);
    let cp = Arc::clone(&catalog_post_calls);

    let server = MockHttpServer::start(move |req| {
        if req.path.contains("/idempotent.parquet") {
            let n = dp.fetch_add(1, Ordering::SeqCst);
            return match n {
                0 => MockResponse::new(503, "Slow Down", Vec::new()),
                1 => MockResponse::new(429, "Too Many Requests", Vec::new()),
                _ => MockResponse::new(200, "OK", Vec::new()).with_header("ETag", "\"ok\""),
            };
        }
        if req.path.contains("/cas-match.json") {
            cm.fetch_add(1, Ordering::SeqCst);
            return MockResponse::new(503, "Slow Down", Vec::new());
        }
        if req.path.contains("/cas-create.json") {
            cc.fetch_add(1, Ordering::SeqCst);
            return MockResponse::new(429, "Too Many Requests", Vec::new());
        }
        if req.path.ends_with("/tables/events") && req.method == "GET" {
            let n = cg.fetch_add(1, Ordering::SeqCst);
            if n < 2 {
                return MockResponse::new(429, "Too Many Requests", Vec::new());
            }
            let body = serde_json::to_vec(&json!({"metadata": {"table-uuid": "ok"}})).unwrap();
            return MockResponse::new(200, "OK", body);
        }
        if req.path.ends_with("/tables/events") && req.method == "POST" {
            cp.fetch_add(1, Ordering::SeqCst);
            return MockResponse::new(503, "Service Unavailable", Vec::new());
        }
        MockResponse::new(404, "Not Found", Vec::new())
    });

    let limiter = Arc::new(S3AimdLimiter::new(AimdConfig {
        data_initial_limit: 8,
        data_min_limit: 2,
        control_initial_limit: 8,
        control_min_limit: 2,
        initial_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(20),
        request_deadline: Duration::from_secs(5),
        max_idempotent_retries: 3,
        ..AimdConfig::default()
    }));

    let store = S3Store::with_refresh(
        "s3://bucket/table",
        test_session(server.endpoint(), "ak", None),
        || exn::bail!(IcebergError::new("unexpected refresh")),
    )?
    .with_aimd(Arc::clone(&limiter));

    let catalog = RestCatalog::new(
        Arc::new(MemoryStore::default()),
        format!("{}/tables", server.endpoint()),
        "events".into(),
        None,
    )
    .with_aimd(Arc::clone(&limiter));

    // Idempotent DataPut retries across 503 + 429 and succeeds on 3rd attempt.
    store.put("s3://bucket/table/idempotent.parquet", b"payload".to_vec())?;
    assert_eq!(data_put_calls.load(Ordering::SeqCst), 3);
    assert_eq!(limiter.snapshot(PermitPool::DataPut).limit, 2);

    // Idempotent RestCatalog::metadata retries across 429 and succeeds on 3rd attempt.
    let meta = catalog.metadata()?;
    assert_eq!(meta["table-uuid"], "ok");
    assert_eq!(catalog_get_calls.load(Ordering::SeqCst), 3);

    // Reset a fresh limiter to verify Control halving on UnknownOutcome without retry.
    let limiter2 = Arc::new(S3AimdLimiter::new(AimdConfig {
        control_initial_limit: 8,
        control_min_limit: 2,
        initial_backoff: Duration::from_millis(5),
        request_deadline: Duration::from_secs(5),
        max_idempotent_retries: 3,
        ..AimdConfig::default()
    }));
    let store2 = store.with_aimd(Arc::clone(&limiter2));
    let catalog2 = catalog.with_aimd(Arc::clone(&limiter2));

    // Unknown-outcome put_if_match MUST NOT retry on 503; surfaces UnknownOutcome and halves 8 ->
    // 4.
    let err = store2
        .put_if_match("s3://bucket/table/cas-match.json", vec![1], "\"v0\"")
        .unwrap_err();
    assert_eq!(cas_match_calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        postberg_iceberg::find_aimd_error(&err),
        Some(AimdError::UnknownOutcome {
            pool: PermitPool::Control,
            status: Some(503),
            ..
        })
    ));
    assert_eq!(limiter2.snapshot(PermitPool::Control).limit, 4);

    // Unknown-outcome put_if_none_match MUST NOT retry on 429; halves 4 -> 2.
    let err = store2
        .put_if_none_match("s3://bucket/table/cas-create.json", vec![1])
        .unwrap_err();
    assert_eq!(cas_create_calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        postberg_iceberg::find_aimd_error(&err),
        Some(AimdError::UnknownOutcome {
            pool: PermitPool::Control,
            status: Some(429),
            ..
        })
    ));
    assert_eq!(limiter2.snapshot(PermitPool::Control).limit, 2);

    // Unknown-outcome RestCatalog::submit MUST NOT retry on 503; stays at floor 2.
    let err = catalog2.submit(&json!({"updates": []})).unwrap_err();
    assert_eq!(catalog_post_calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        postberg_iceberg::find_aimd_error(&err),
        Some(AimdError::UnknownOutcome {
            pool: PermitPool::Control,
            status: Some(503),
            ..
        })
    ));
    assert_eq!(limiter2.snapshot(PermitPool::Control).limit, 2);
    assert_eq!(limiter2.snapshot(PermitPool::Control).in_flight, 0);
    Ok(())
}

#[test]
fn s3_store_e2e_throttle_then_30s_clock_recovery_back_to_initial_limit() -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_srv = Arc::clone(&calls);
    let server = MockHttpServer::start(move |_req| {
        if calls_srv.fetch_add(1, Ordering::SeqCst) < 2 {
            MockResponse::new(503, "Slow Down", Vec::new())
        } else {
            MockResponse::new(200, "OK", Vec::new()).with_header("ETag", "\"ok\"")
        }
    });

    let clock = Arc::new(ManualClock::new());
    let limiter = Arc::new(S3AimdLimiter::with_clock(
        AimdConfig {
            data_initial_limit: 8,
            data_min_limit: 2,
            recovery_interval: Duration::from_secs(30),
            initial_backoff: Duration::from_millis(2),
            max_backoff: Duration::from_millis(10),
            request_deadline: Duration::from_secs(5),
            max_idempotent_retries: 4,
            ..AimdConfig::default()
        },
        clock.clone(),
    ));

    let store = S3Store::with_refresh(
        "s3://bucket/table",
        test_session(server.endpoint(), "ak", None),
        || exn::bail!(IcebergError::new("unexpected refresh")),
    )?
    .with_aimd(Arc::clone(&limiter));

    // Two 503s halve 8 -> 4 -> 2, then 3rd attempt succeeds.
    store.put("s3://bucket/table/p0.parquet", vec![1, 2, 3])?;
    assert_eq!(limiter.snapshot(PermitPool::DataPut).limit, 2);

    // Sustained throttle-free PUTs every 30s recover +1 up to 8.
    for expected in 3..=8 {
        clock.advance(Duration::from_secs(30));
        store.put(
            &format!("s3://bucket/table/p{expected}.parquet"),
            vec![expected as u8],
        )?;
        assert_eq!(limiter.snapshot(PermitPool::DataPut).limit, expected);
    }
    assert_eq!(limiter.snapshot(PermitPool::DataPut).in_flight, 0);
    Ok(())
}

#[test]
fn idempotent_put_exhaustion_returns_throttled_and_clamps_retry_after() -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_srv = Arc::clone(&calls);
    let server = MockHttpServer::start(move |_req| {
        calls_srv.fetch_add(1, Ordering::SeqCst);
        MockResponse::new(503, "Slow Down", Vec::new()).with_header("Retry-After", "60")
    });

    let limiter = Arc::new(S3AimdLimiter::new(AimdConfig {
        data_initial_limit: 4,
        data_min_limit: 2,
        initial_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(15),
        request_deadline: Duration::from_secs(5),
        max_idempotent_retries: 2,
        ..AimdConfig::default()
    }));

    let store = S3Store::with_refresh(
        "s3://bucket/table",
        test_session(server.endpoint(), "ak", None),
        || exn::bail!(IcebergError::new("unexpected refresh")),
    )?
    .with_aimd(Arc::clone(&limiter));

    let start = Instant::now();
    let err = store
        .put("s3://bucket/table/always-503.parquet", vec![1])
        .unwrap_err();
    // Retry-After: 60s must be clamped by max_backoff (15ms), so 3 attempts finish quickly.
    assert!(start.elapsed() < Duration::from_secs(1));
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert!(matches!(
        postberg_iceberg::find_aimd_error(&err),
        Some(AimdError::Throttled {
            pool: PermitPool::DataPut,
            semantics: RequestSemantics::Idempotent,
            status: 503,
        })
    ));
    let snap = limiter.snapshot(PermitPool::DataPut);
    assert_eq!(snap.limit, 2);
    assert_eq!(snap.in_flight, 0);
    assert_eq!(snap.throttle_events, 3);
    Ok(())
}

#[test]
fn catalog_frames_distinguish_rejection_from_ambiguous_commit() {
    use postberg_iceberg::CatalogRejection;
    use postberg_iceberg::InvalidCommitResponse;
    use postberg_iceberg::find_error;
    for (status, body, rejected) in [
        (
            409,
            r#"{"error":{"code":409,"type":"CommitFailedException","message":"conflict"}}"#,
            true,
        ),
        (409, "gateway error", false),
        (200, "truncated response", false),
    ] {
        let server = MockHttpServer::start(move |_| {
            MockResponse::new(status, "Test", body.as_bytes().to_vec())
        });
        let catalog = RestCatalog::new(
            Arc::new(MemoryStore::default()),
            format!("{}/tables", server.endpoint()),
            "events".into(),
            None,
        );
        let err = catalog.submit(&json!({"updates":[]})).unwrap_err();
        assert_eq!(find_error::<CatalogRejection>(&err).is_some(), rejected);
        assert_eq!(
            find_error::<InvalidCommitResponse>(&err).is_some(),
            status == 200
        );
        assert_eq!(find_error::<serde_json::Error>(&err).is_some(), !rejected);
    }
}
