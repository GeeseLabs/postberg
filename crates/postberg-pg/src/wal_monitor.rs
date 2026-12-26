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

//! Cluster-wide WAL production and independent slot and physical storage limits.
use std::collections::VecDeque;
use std::time::Duration;
use std::time::Instant;

use exn::OptionExt;
use exn::ResultExt;
use exn::ensure;

use crate::Certification;
use crate::PgError;
use crate::Result;
use crate::SlotObservation;
use crate::parse_lsn;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WalLagLevel {
    Normal,
    Elevated,
    Critical,
}

#[derive(Debug, Clone)]
pub struct WalSample {
    pub current_lsn: u64,
    pub slot: SlotObservation,
    pub xmin: Option<u32>,
    pub catalog_xmin: Option<u32>,
    pub oldest_active_seconds: Option<i64>,
    pub oldest_prepared_seconds: Option<i64>,
    /// Physical free storage on the PostgreSQL database volume, if an authoritative
    /// DB volume probe is configured. Never populate with a local consumer spool mount.
    pub physical_free_bytes: Option<u64>,
}

#[derive(Debug)]
pub struct WalHealthSnapshot {
    pub sample: WalSample,
    pub retained_bytes: u64,
    pub confirmed_lag_bytes: u64,
    pub peak_bytes_per_second: u64,
    pub slot_limit_tte: Option<Duration>,
    pub physical_disk_tte: Option<Duration>,
    /// Unknown until a positive production rate is observed, unless already full.
    pub tte: Option<Duration>,
    pub level: WalLagLevel,
}

impl WalHealthSnapshot {
    pub fn poll_interval(&self) -> Duration {
        Duration::from_secs(if self.level == WalLagLevel::Normal {
            5
        } else {
            2
        })
    }
}

/// Keep one monitor per source across polls, including idle periods.
pub struct WalMonitor {
    elevated: Duration,
    critical: Duration,
    peak_window: Duration,
    previous: Option<(Instant, u64)>,
    samples: VecDeque<(Instant, u64)>,
}

impl Default for WalMonitor {
    fn default() -> Self {
        Self {
            elevated: Duration::from_secs(900),
            critical: Duration::from_secs(300),
            peak_window: Duration::from_secs(300),
            previous: None,
            samples: VecDeque::new(),
        }
    }
}

impl WalMonitor {
    pub fn new(elevated: Duration, critical: Duration) -> Result<Self> {
        ensure!(
            critical < elevated,
            PgError::new("critical TTE must be below elevated TTE")
        );
        Ok(Self {
            elevated,
            critical,
            ..Self::default()
        })
    }

    pub fn with_peak_window(mut self, window: Duration) -> Result<Self> {
        ensure!(
            !window.is_zero(),
            PgError::new("peak_window must be non-zero")
        );
        self.peak_window = window;
        Ok(self)
    }

    /// Probe the database volume (or read a cached provider metric), never the
    /// local consumer spool. Return `Ok(None)` when no authoritative DB volume
    /// probe is configured. Probe errors must propagate to the caller.
    pub async fn poll(
        &mut self,
        cert: &Certification,
        physical_free: impl FnOnce() -> Result<Option<u64>>,
    ) -> Result<WalHealthSnapshot> {
        self.poll_slot(&cert.client, &cert.source.slot, physical_free)
            .await
    }

    pub async fn poll_slot(
        &mut self,
        client: &tokio_postgres::Client,
        slot: &str,
        physical_free: impl FnOnce() -> Result<Option<u64>>,
    ) -> Result<WalHealthSnapshot> {
        let version: i32 = client
            .query_one("SELECT current_setting('server_version_num')::int", &[])
            .await
            .map_err(|e| crate::raise_tokio_postgres(e, "failed to query server_version_num"))?
            .try_get(0)
            .or_raise(|| PgError::new("failed to decode server_version_num"))?;
        ensure!(
            (140000..180000).contains(&version),
            PgError::new(format!("unsupported PostgreSQL version {version}"))
        );
        let row = client
            .query_opt(
                "SELECT pg_current_wal_lsn()::text, restart_lsn::text, confirmed_flush_lsn::text,
                    wal_status, safe_wal_size, xmin::text, catalog_xmin::text,
                    to_jsonb(s)->>'invalidation_reason',
                    (SELECT floor(extract(epoch FROM clock_timestamp() - min(xact_start)))::bigint
                     FROM pg_stat_activity WHERE pid <> pg_backend_pid()),
                    (SELECT floor(extract(epoch FROM clock_timestamp() - min(prepared)))::bigint
                     FROM pg_prepared_xacts)
             FROM pg_replication_slots s WHERE slot_name = $1 AND database = current_database()
             AND plugin = 'pgoutput'",
                &[&slot],
            )
            .await
            .map_err(|e| {
                crate::raise_tokio_postgres(
                    e,
                    format!("failed to query WAL health for slot '{slot}'"),
                )
            })?
            .ok_or_raise(|| PgError::new("missing pgoutput replication slot"))?;
        let now = Instant::now();
        let sample = WalSample {
            current_lsn: parse_lsn(
                row.try_get(0)
                    .or_raise(|| PgError::new("failed to decode pg_current_wal_lsn"))?,
            )?,
            slot: SlotObservation {
                restart: row
                    .try_get::<_, Option<&str>>(1)
                    .or_raise(|| PgError::new("failed to decode restart_lsn"))?
                    .map(parse_lsn)
                    .transpose()?,
                confirmed: parse_lsn(
                    row.try_get::<_, Option<&str>>(2)
                        .or_raise(|| PgError::new("failed to decode confirmed_flush_lsn"))?
                        .ok_or_raise(|| PgError::new("slot has no confirmed_flush_lsn"))?,
                )?,
                wal_status: row
                    .try_get(3)
                    .or_raise(|| PgError::new("failed to decode wal_status"))?,
                safe_wal_size: row
                    .try_get(4)
                    .or_raise(|| PgError::new("failed to decode safe_wal_size"))?,
                invalidation_reason: row
                    .try_get(7)
                    .or_raise(|| PgError::new("failed to decode invalidation_reason"))?,
            },
            xmin: row
                .try_get::<_, Option<&str>>(5)
                .or_raise(|| PgError::new("failed to decode slot xmin"))?
                .map(|s| {
                    s.parse::<u32>()
                        .or_raise(|| PgError::new("invalid slot xmin"))
                })
                .transpose()?,
            catalog_xmin: row
                .try_get::<_, Option<&str>>(6)
                .or_raise(|| PgError::new("failed to decode slot catalog_xmin"))?
                .map(|s| {
                    s.parse::<u32>()
                        .or_raise(|| PgError::new("invalid slot catalog_xmin"))
                })
                .transpose()?,
            oldest_active_seconds: row
                .try_get(8)
                .or_raise(|| PgError::new("failed to decode oldest_active_seconds"))?,
            oldest_prepared_seconds: row
                .try_get(9)
                .or_raise(|| PgError::new("failed to decode oldest_prepared_seconds"))?,
            physical_free_bytes: physical_free()?,
        };
        self.observe(now, sample)
    }

    pub fn observe(&mut self, now: Instant, sample: WalSample) -> Result<WalHealthSnapshot> {
        let current = sample.current_lsn;
        let confirmed = sample.slot.validate()?;
        let restart = sample
            .slot
            .restart
            .ok_or_raise(|| PgError::new("missing restart_lsn"))?;
        ensure!(
            current >= confirmed,
            PgError::new("confirmed_flush_lsn ahead of current WAL")
        );
        if let Some((then, lsn)) = self.previous {
            let elapsed = now.duration_since(then).as_nanos();
            ensure!(
                elapsed > 0 && current >= lsn,
                PgError::new("nonmonotonic WAL sample")
            );
            // Round rate up and remaining seconds down for conservative alarms.
            let rate = (u128::from(current - lsn) * 1_000_000_000).div_ceil(elapsed);
            let rate = u64::try_from(rate).unwrap_or(u64::MAX);
            self.samples.push_back((now, rate));
            while self
                .samples
                .front()
                .is_some_and(|(t, _)| now.duration_since(*t) > self.peak_window)
            {
                self.samples.pop_front();
            }
        }
        self.previous = Some((now, current));
        let peak = self.samples.iter().map(|&(_, r)| r).max().unwrap_or(0);
        let remaining = |bytes: u64| {
            if bytes == 0 {
                Some(Duration::ZERO)
            } else {
                bytes.checked_div(peak).map(Duration::from_secs)
            }
        };
        let slot_limit_tte = sample
            .slot
            .safe_wal_size
            .and_then(|bytes| remaining(u64::try_from(bytes).unwrap_or(0)));
        let physical_disk_tte = sample.physical_free_bytes.and_then(remaining);
        let tte = slot_limit_tte.into_iter().chain(physical_disk_tte).min();
        let level = match tte {
            Some(t) if t <= self.critical => WalLagLevel::Critical,
            Some(t) if t <= self.elevated => WalLagLevel::Elevated,
            _ => WalLagLevel::Normal,
        };
        Ok(WalHealthSnapshot {
            sample,
            retained_bytes: current - restart,
            confirmed_lag_bytes: current - confirmed,
            peak_bytes_per_second: peak,
            slot_limit_tte,
            physical_disk_tte,
            tte,
            level,
        })
    }
}
