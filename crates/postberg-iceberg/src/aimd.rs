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

//! Deadlock-free S3 and Iceberg Catalog AIMD congestion control (RFC-0002 §4.5).
//!
//! Key safety invariants:
//! 1. `DataPut` and `Control` use completely independent permit pools and locks, so data-plane
//!    saturation or throttling can never starve or deadlock checkpoint CAS, credential refreshes,
//!    or catalog control calls.
//! 2. HTTP 503/429 responses halve the target concurrency (down to `min_limit`, default `2`) for
//!    *future admissions only* — already-held permits are never revoked.
//! 3. [`AimdPermit::record_throttle`] consumes `self`, releasing the permit *before* returning the
//!    backoff duration so callers never sleep while holding a permit.
//! 4. Every admission and HTTP attempt is bounded by a strict per-request deadline.
//! 5. [`RequestSemantics::Idempotent`] retries are strictly separated from
//!    [`RequestSemantics::UnknownOutcome`] calls (conditional CAS / catalog commit POST), which
//!    must never be blindly retried on ambiguous outcomes.

use std::fmt;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use crate::Result;

/// Monotonic clock source for AIMD recovery windows and per-request deadlines.
pub trait AimdClock: Send + Sync {
    fn now(&self) -> Instant;
}

/// Real monotonic clock backed by [`Instant::now`].
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl AimdClock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

/// Independent permit pools separating data-plane uploads from control-plane I/O.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PermitPool {
    /// Data object PUTs, bulk uploads, and ordinary data-plane object I/O.
    DataPut,
    /// Nested/checkpoint PUTs, conditional CAS, credential refresh, and catalog
    /// control operations.
    Control,
}

impl fmt::Display for PermitPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DataPut => f.write_str("data_put"),
            Self::Control => f.write_str("control"),
        }
    }
}

/// Retry and outcome classification for an HTTP operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestSemantics {
    /// Safe to retry after releasing the permit and sleeping backoff
    /// (e.g. immutable object PUT, GET, range read, list, DELETE).
    Idempotent,
    /// Must NOT be blindly retried on throttle, timeout, or transport ambiguity
    /// (e.g. conditional checkpoint CAS or Iceberg catalog commit POST);
    /// callers must enter conclusive unknown-outcome resolution.
    UnknownOutcome,
}

/// Structured error surfaced by [`S3AimdLimiter`] and AIMD-wrapped transports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AimdError {
    /// Per-request deadline expired while waiting for a permit or awaiting I/O.
    DeadlineExceeded {
        pool: PermitPool,
        semantics: RequestSemantics,
        detail: String,
    },
    /// Idempotent retries were exhausted after repeated HTTP 503/429 responses.
    Throttled {
        pool: PermitPool,
        semantics: RequestSemantics,
        status: u16,
    },
    /// An unknown-outcome operation experienced an ambiguous failure (throttle,
    /// transport error, or 5xx) and requires conclusive read-back resolution.
    UnknownOutcome {
        pool: PermitPool,
        status: Option<u16>,
        detail: String,
    },
}

impl fmt::Display for AimdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DeadlineExceeded { pool, detail, .. } => {
                write!(f, "S3 AIMD [{pool}] deadline exceeded: {detail}")
            }
            Self::Throttled { pool, status, .. } => {
                write!(f, "S3 AIMD [{pool}] throttled with HTTP {status}")
            }
            Self::UnknownOutcome {
                pool,
                status,
                detail,
            } => match status {
                Some(code) => {
                    write!(
                        f,
                        "S3 AIMD [{pool}] unknown outcome (HTTP {code}): {detail}"
                    )
                }
                None => write!(f, "S3 AIMD [{pool}] unknown outcome: {detail}"),
            },
        }
    }
}

impl std::error::Error for AimdError {}

/// Configuration for [`S3AimdLimiter`].
#[derive(Debug, Clone)]
pub struct AimdConfig {
    /// Initial and maximum concurrency for [`PermitPool::DataPut`].
    pub data_initial_limit: usize,
    /// Minimum concurrency floor for [`PermitPool::DataPut`] (RFC §4.5 default: 2).
    pub data_min_limit: usize,
    /// Initial and maximum concurrency for [`PermitPool::Control`].
    pub control_initial_limit: usize,
    /// Minimum concurrency floor for [`PermitPool::Control`] (RFC §4.5 default: 2).
    pub control_min_limit: usize,
    /// Sustained throttle-free duration before increasing concurrency by `+1`
    /// toward `initial_limit` (RFC §4.5 default: 30s).
    pub recovery_interval: Duration,
    /// Strict per-request deadline covering permit admission, HTTP I/O, and
    /// idempotent retry backoff.
    pub request_deadline: Duration,
    /// Initial exponential backoff duration after a 503/429 throttle.
    pub initial_backoff: Duration,
    /// Upper bound on per-retry backoff sleep duration.
    pub max_backoff: Duration,
    /// Maximum retry attempts for [`RequestSemantics::Idempotent`] operations.
    pub max_idempotent_retries: usize,
}

impl Default for AimdConfig {
    fn default() -> Self {
        Self::for_cpus(crate::effective_cpus())
    }
}

impl AimdConfig {
    fn for_cpus(cpus: usize) -> Self {
        let control = cpus.clamp(1, 64);
        Self {
            data_initial_limit: control * 2,
            data_min_limit: 2,
            control_initial_limit: control,
            control_min_limit: control.min(2),
            recovery_interval: Duration::from_secs(30),
            request_deadline: Duration::from_secs(30),
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_secs(2),
            max_idempotent_retries: 7,
        }
    }
}

/// Point-in-time snapshot of a single AIMD permit pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolSnapshot {
    pub pool: PermitPool,
    pub limit: usize,
    pub initial_limit: usize,
    pub min_limit: usize,
    pub in_flight: usize,
    pub throttle_events: u64,
    pub recovery_events: u64,
    pub timeout_events: u64,
}

struct PoolState {
    initial_limit: usize,
    min_limit: usize,
    limit: usize,
    in_flight: usize,
    recovery_anchor: Option<Instant>,
    throttle_events: u64,
    recovery_events: u64,
    timeout_events: u64,
}

struct Pool {
    kind: PermitPool,
    state: Mutex<PoolState>,
    available: Condvar,
}

impl Pool {
    fn new(kind: PermitPool, initial_limit: usize, min_limit: usize) -> Self {
        let min_limit = min_limit.max(1);
        let initial_limit = initial_limit.max(min_limit);
        Self {
            kind,
            state: Mutex::new(PoolState {
                initial_limit,
                min_limit,
                limit: initial_limit,
                in_flight: 0,
                recovery_anchor: None,
                throttle_events: 0,
                recovery_events: 0,
                timeout_events: 0,
            }),
            available: Condvar::new(),
        }
    }

    fn snapshot(&self) -> PoolSnapshot {
        let state = self.state.lock().unwrap();
        PoolSnapshot {
            pool: self.kind,
            limit: state.limit,
            initial_limit: state.initial_limit,
            min_limit: state.min_limit,
            in_flight: state.in_flight,
            throttle_events: state.throttle_events,
            recovery_events: state.recovery_events,
            timeout_events: state.timeout_events,
        }
    }
}

/// Deadlock-free AIMD concurrency limiter with isolated `DataPut` and `Control` pools.
pub struct S3AimdLimiter {
    config: AimdConfig,
    clock: Arc<dyn AimdClock>,
    data_put: Arc<Pool>,
    control: Arc<Pool>,
    shutdown: Mutex<Option<Arc<AtomicBool>>>,
}

impl Default for S3AimdLimiter {
    fn default() -> Self {
        Self::new(AimdConfig::default())
    }
}

impl S3AimdLimiter {
    /// Create a limiter backed by [`SystemClock`].
    pub fn new(config: AimdConfig) -> Self {
        Self::with_clock(config, Arc::new(SystemClock))
    }

    /// Create a limiter with an injected [`AimdClock`] (e.g. for deterministic
    /// millisecond-level testing of the 30-second recovery law).
    pub fn with_clock(config: AimdConfig, clock: Arc<dyn AimdClock>) -> Self {
        let data_put = Arc::new(Pool::new(
            PermitPool::DataPut,
            config.data_initial_limit,
            config.data_min_limit,
        ));
        let control = Arc::new(Pool::new(
            PermitPool::Control,
            config.control_initial_limit,
            config.control_min_limit,
        ));
        Self {
            config,
            clock,
            data_put,
            control,
            shutdown: Mutex::new(None),
        }
    }

    /// Register a cooperative shutdown flag so retry backoff sleeps abort immediately
    /// when `SIGTERM` or `SIGINT` is received.
    pub fn set_shutdown(&self, shutdown: Arc<AtomicBool>) {
        *self.shutdown.lock().unwrap() = Some(shutdown);
    }

    /// Returns `true` if the cooperative shutdown flag has been triggered.
    pub fn is_shutting_down(&self) -> bool {
        self.shutdown
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
    }

    /// Sleep up to `duration` for retry backoff, returning `false` immediately if
    /// shutdown is triggered.
    pub fn sleep_backoff(&self, duration: Duration) -> bool {
        if self.is_shutting_down() {
            return false;
        }
        let step = Duration::from_millis(25);
        let mut remaining = duration;
        while !remaining.is_zero() {
            if self.is_shutting_down() {
                return false;
            }
            let chunk = remaining.min(step);
            std::thread::sleep(chunk);
            remaining = remaining.saturating_sub(chunk);
        }
        !self.is_shutting_down()
    }

    pub fn config(&self) -> &AimdConfig {
        &self.config
    }

    pub fn now(&self) -> Instant {
        self.clock.now()
    }

    /// Compute the per-request deadline starting from `self.now()`.
    pub fn deadline(&self) -> Instant {
        self.clock.now() + self.config.request_deadline
    }

    /// Remaining duration before `deadline`, or [`Duration::ZERO`] if expired.
    pub fn remaining(&self, deadline: Instant) -> Duration {
        deadline.saturating_duration_since(self.clock.now())
    }

    /// Returns `true` for HTTP throttle statuses (`429 Too Many Requests`,
    /// `503 Service Unavailable`).
    pub fn is_throttle_status(status: u16) -> bool {
        matches!(status, 429 | 503)
    }

    /// Compute the bounded exponential backoff for a given retry `attempt`
    /// (0-indexed), respecting an optional `Retry-After` hint capped by
    /// `config.max_backoff`.
    pub fn backoff_duration(&self, attempt: usize, retry_after: Option<Duration>) -> Duration {
        let factor = 1u32.checked_shl(attempt.min(10) as u32).unwrap_or(u32::MAX);
        let exp = self.config.initial_backoff.saturating_mul(factor);
        let raw = match retry_after {
            Some(hint) => exp.max(hint),
            None => exp,
        };
        raw.min(self.config.max_backoff)
    }

    fn pool(&self, kind: PermitPool) -> &Arc<Pool> {
        match kind {
            PermitPool::DataPut => &self.data_put,
            PermitPool::Control => &self.control,
        }
    }

    /// Inspect current limit, in-flight count, and event counters for a pool.
    pub fn snapshot(&self, kind: PermitPool) -> PoolSnapshot {
        self.pool(kind).snapshot()
    }

    /// Attempt to acquire a permit immediately without blocking.
    pub fn try_acquire(&self, kind: PermitPool) -> Option<AimdPermit> {
        let pool = self.pool(kind);
        let mut state = pool.state.lock().unwrap();
        if state.in_flight < state.limit {
            state.in_flight += 1;
            Some(AimdPermit::new(
                Arc::clone(pool),
                Arc::clone(&self.clock),
                self.config.clone(),
            ))
        } else {
            None
        }
    }

    /// Acquire a permit using the configured `request_deadline`.
    pub fn acquire(&self, kind: PermitPool, semantics: RequestSemantics) -> Result<AimdPermit> {
        self.acquire_with_deadline(kind, semantics, self.deadline())
    }

    /// Acquire a permit, blocking at most until `deadline`.
    pub fn acquire_with_deadline(
        &self,
        kind: PermitPool,
        semantics: RequestSemantics,
        deadline: Instant,
    ) -> Result<AimdPermit> {
        let pool = self.pool(kind);
        let mut state = pool.state.lock().unwrap();
        loop {
            if state.in_flight < state.limit {
                if self.clock.now() > deadline {
                    state.timeout_events += 1;
                    return Err(crate::error::failure(AimdError::DeadlineExceeded {
                        pool: kind,
                        semantics,
                        detail: "request deadline already expired before permit admission".into(),
                    }));
                }
                state.in_flight += 1;
                return Ok(AimdPermit::new(
                    Arc::clone(pool),
                    Arc::clone(&self.clock),
                    self.config.clone(),
                ));
            }
            let remaining = deadline.saturating_duration_since(self.clock.now());
            if remaining.is_zero() {
                state.timeout_events += 1;
                return Err(crate::error::failure(AimdError::DeadlineExceeded {
                    pool: kind,
                    semantics,
                    detail: "timed out waiting for permit".into(),
                }));
            }
            let (next_state, wait) = pool.available.wait_timeout(state, remaining).unwrap();
            state = next_state;
            if state.in_flight >= state.limit && wait.timed_out() {
                state.timeout_events += 1;
                return Err(crate::error::failure(AimdError::DeadlineExceeded {
                    pool: kind,
                    semantics,
                    detail: "timed out waiting for permit".into(),
                }));
            }
        }
    }

    /// Record a timeout that occurred outside a held permit (e.g. during
    /// backoff budget exhaustion).
    pub(crate) fn record_timeout_counter(&self, kind: PermitPool) {
        let mut state = self.pool(kind).state.lock().unwrap();
        state.timeout_events += 1;
    }
}

/// RAII concurrency permit for a single [`PermitPool`].
///
/// Consuming methods (`record_success`, `record_throttle`, `record_timeout`,
/// `release`) release the permit immediately, making it impossible for callers
/// using `record_throttle` to sleep for backoff while still holding a permit.
pub struct AimdPermit {
    pool: Arc<Pool>,
    clock: Arc<dyn AimdClock>,
    config: AimdConfig,
    released: bool,
}

enum ReleaseAction {
    Success,
    Throttle {
        attempt: usize,
        retry_after: Option<Duration>,
    },
    Timeout,
    Neutral,
}

impl AimdPermit {
    fn new(pool: Arc<Pool>, clock: Arc<dyn AimdClock>, config: AimdConfig) -> Self {
        Self {
            pool,
            clock,
            config,
            released: false,
        }
    }

    pub fn pool(&self) -> PermitPool {
        self.pool.kind
    }

    /// Record a successful (non-throttled) request, advancing concurrency by
    /// `+1` if `recovery_interval` has elapsed without throttling, and release
    /// the permit immediately.
    pub fn record_success(mut self) {
        let _ = self.release_inner(ReleaseAction::Success);
    }

    /// Record an HTTP `503`/`429` throttle:
    /// 1. Halves future admission limit down to `min_limit` (never revoking other currently held
    ///    permits),
    /// 2. Resets the throttle-free recovery timer,
    /// 3. Releases this permit *immediately* before returning, and
    /// 4. Returns the backoff [`Duration`] to sleep after release.
    pub fn record_throttle(mut self, attempt: usize, retry_after: Option<Duration>) -> Duration {
        self.release_inner(ReleaseAction::Throttle {
            attempt,
            retry_after,
        })
    }

    /// Record a per-request timeout and release the permit immediately.
    pub fn record_timeout(mut self) {
        let _ = self.release_inner(ReleaseAction::Timeout);
    }

    /// Release the permit without modifying AIMD concurrency limits.
    pub fn release(mut self) {
        let _ = self.release_inner(ReleaseAction::Neutral);
    }

    fn release_inner(&mut self, action: ReleaseAction) -> Duration {
        if self.released {
            return Duration::ZERO;
        }
        self.released = true;
        let now = self.clock.now();
        let mut backoff = Duration::ZERO;
        let mut state = self.pool.state.lock().unwrap();
        state.in_flight = state.in_flight.saturating_sub(1);
        match action {
            ReleaseAction::Success => {
                if state.limit < state.initial_limit {
                    match state.recovery_anchor {
                        Some(anchor)
                            if now.saturating_duration_since(anchor)
                                >= self.config.recovery_interval =>
                        {
                            state.limit = (state.limit + 1).min(state.initial_limit);
                            state.recovery_events += 1;
                            state.recovery_anchor = if state.limit < state.initial_limit {
                                Some(now)
                            } else {
                                None
                            };
                        }
                        None => {
                            state.recovery_anchor = Some(now);
                        }
                        Some(_) => {}
                    }
                }
            }
            ReleaseAction::Throttle {
                attempt,
                retry_after,
            } => {
                state.limit = (state.limit / 2).max(state.min_limit);
                state.throttle_events += 1;
                state.recovery_anchor = if state.limit < state.initial_limit {
                    Some(now)
                } else {
                    None
                };
                let factor = 1u32.checked_shl(attempt.min(10) as u32).unwrap_or(u32::MAX);
                let exp = self.config.initial_backoff.saturating_mul(factor);
                backoff = match retry_after {
                    Some(hint) => exp.max(hint),
                    None => exp,
                }
                .min(self.config.max_backoff);
            }
            ReleaseAction::Timeout => {
                state.timeout_events += 1;
            }
            ReleaseAction::Neutral => {}
        }
        if state.in_flight < state.limit {
            self.pool.available.notify_all();
        }
        backoff
    }
}

impl Drop for AimdPermit {
    fn drop(&mut self) {
        if !self.released {
            let _ = self.release_inner(ReleaseAction::Neutral);
        }
    }
}

/// Parse an integer-seconds `Retry-After` header if present.
pub(crate) fn parse_retry_after(response: &reqwest::blocking::Response) -> Option<Duration> {
    response
        .headers()
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
        .map(Duration::from_secs)
}

#[test]
fn permit_ranges_follow_cpu_capacity() {
    for (cpus, data, control) in [(1, 2, 1), (8, 16, 8), (48, 96, 48), (256, 128, 64)] {
        let config = AimdConfig::for_cpus(cpus);
        assert_eq!(
            (config.data_initial_limit, config.control_initial_limit),
            (data, control)
        );
        assert!(config.control_min_limit <= control);
    }
}
