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

//! Operator attestations describe enforced guarantees. A maintenance
//! status (including Disabled) is never evidence of a completed drain.
use exn::OptionExt;
use exn::ensure;
use serde::Deserialize;
use serde_json::Value;

use crate::IcebergError;
use crate::Result;

#[derive(Clone, Copy, Deserialize, Debug)]
#[serde(rename_all = "snake_case")]
pub enum Exclusion {
    InceptionExclusion,
    VerifiedCutover,
}

/// Default minimum number of recent snapshots retained when no explicit snapshot
/// bounds are configured, preserving a safe downstream incremental polling window
/// (e.g. GooseFlow) under sub-second flushes.
pub const DEFAULT_MIN_SNAPSHOTS_TO_KEEP: u64 = 128;

/// Default maximum snapshot age (15 minutes) retained when no explicit snapshot
/// bounds are configured.
pub const DEFAULT_MAX_SNAPSHOT_AGE_MS: u64 = 15 * 60 * 1000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpirePolicy {
    pub min_snapshots_to_keep: u64,
    pub max_snapshot_age_ms: u64,
    /// When `true` (auto-default sliding window), `retain_history` dynamically
    /// clamps the oldest unprotected snapshots if `metadata.json` approaches
    /// `HEADROOM`, keeping as large a window as fits safely without dropping to `1`.
    /// When `false` (explicit operator bounds), `retain_history` honors the bounds
    /// strictly and fails closed if `metadata.json` exceeds `HEADROOM`.
    pub dynamic_headroom_clamp: bool,
}

impl ExpirePolicy {
    /// Default sliding-window retention policy for Postberg-owned tables.
    pub const fn default_window() -> Self {
        Self {
            min_snapshots_to_keep: DEFAULT_MIN_SNAPSHOTS_TO_KEEP,
            max_snapshot_age_ms: DEFAULT_MAX_SNAPSHOT_AGE_MS,
            dynamic_headroom_clamp: true,
        }
    }
}

#[derive(Clone, Copy, Deserialize, Debug)]
#[serde(tag = "retention_owner", rename_all = "lowercase", deny_unknown_fields)]
pub enum Retention {
    Postberg {
        exclusion: Exclusion,
        #[serde(default)]
        list_delete_granted: bool,
        #[serde(default)]
        min_snapshots_to_keep: Option<u64>,
        #[serde(default)]
        max_snapshot_age_hours: Option<u64>,
        #[serde(default)]
        max_snapshot_age_ms: Option<u64>,
    },
    Catalog {
        max_snapshot_age_hours: u64,
        min_snapshots_to_keep: u64,
        min_commit_interval_ms: u64,
        consumer_lifetime_ms: u64,
        stage_to_outcome_ms: u64,
        /// Enforced maximum from downstream admission to definitive outcome.
        post_to_outcome_ms: u64,
        orphan_window_ms: u64,
    },
}
impl Retention {
    pub fn postberg(exclusion: Exclusion, list_delete_granted: bool) -> Self {
        Self::Postberg {
            exclusion,
            list_delete_granted,
            min_snapshots_to_keep: None,
            max_snapshot_age_hours: None,
            max_snapshot_age_ms: None,
        }
    }

    /// Return the configured Postberg snapshot-retention policy for publication
    /// history trimming, regardless of whether physical object deletion is granted.
    pub fn retention_policy(self) -> Option<ExpirePolicy> {
        match self {
            Self::Postberg {
                min_snapshots_to_keep,
                max_snapshot_age_hours,
                max_snapshot_age_ms,
                ..
            } => {
                if min_snapshots_to_keep.is_none()
                    && max_snapshot_age_hours.is_none()
                    && max_snapshot_age_ms.is_none()
                {
                    return Some(ExpirePolicy::default_window());
                }
                let age_ms = max_snapshot_age_ms.unwrap_or_else(|| {
                    max_snapshot_age_hours
                        .unwrap_or(0)
                        .saturating_mul(3_600_000)
                });
                Some(ExpirePolicy {
                    min_snapshots_to_keep: min_snapshots_to_keep.unwrap_or(1).max(1),
                    max_snapshot_age_ms: age_ms,
                    dynamic_headroom_clamp: false,
                })
            }
            Self::Catalog { .. } => None,
        }
    }

    pub fn expire_policy(self) -> Option<ExpirePolicy> {
        match self {
            Self::Postberg {
                list_delete_granted: true,
                ..
            } => self.retention_policy(),
            _ => None,
        }
    }

    pub fn authorize_sweep(self) -> Result<()> {
        ensure!(
            matches!(
                self,
                Self::Postberg {
                    list_delete_granted: true,
                    ..
                }
            ),
            IcebergError::new("exclusive retention and list/delete grants required")
        );
        Ok(())
    }
    pub fn acquire(self, meta: &Value, id: u64, now_ms: u64) -> Result<()> {
        let Self::Catalog {
            max_snapshot_age_hours,
            min_snapshots_to_keep,
            min_commit_interval_ms,
            consumer_lifetime_ms,
            stage_to_outcome_ms,
            post_to_outcome_ms,
            orphan_window_ms,
        } = self
        else {
            return Ok(());
        };
        ensure!(
            consumer_lifetime_ms > 0
                && post_to_outcome_ms > 0
                && post_to_outcome_ms < stage_to_outcome_ms
                && stage_to_outcome_ms < orphan_window_ms,
            IcebergError::new("unproven stage-to-outcome headroom")
        );
        if id == 0 {
            return Ok(());
        }
        ensure!(
            meta["refs"]
                .as_object()
                .is_none_or(|refs| refs.keys().all(|k| k == "main")),
            IcebergError::new("managed expiration incompatible with branches or tags")
        );
        let snapshots = meta["snapshots"]
            .as_array()
            .ok_or_raise(|| IcebergError::new("missing snapshots"))?;
        let snapshot = snapshots
            .iter()
            .find(|s| s["snapshot-id"] == id)
            .ok_or_raise(|| IcebergError::new("snapshot expired"))?;
        let age = now_ms
            .checked_sub(
                snapshot["timestamp-ms"]
                    .as_u64()
                    .ok_or_raise(|| IcebergError::new("missing timestamp"))?,
            )
            .ok_or_raise(|| IcebergError::new("clock skew"))?;
        let by_age = max_snapshot_age_hours
            .checked_mul(3600000)
            .ok_or_raise(|| IcebergError::new("retention overflow"))?
            .saturating_sub(age);
        let newer = meta["last-sequence-number"]
            .as_u64()
            .zip(snapshot["sequence-number"].as_u64())
            .and_then(|(n, s)| n.checked_sub(s))
            .ok_or_raise(|| IcebergError::new("invalid sequence"))?;
        // One commit may arrive immediately. Only subsequent intervals
        // count and only if the rate bound is enforced, never observed.
        let by_count = min_snapshots_to_keep
            .saturating_sub(newer)
            .saturating_sub(1)
            .checked_mul(min_commit_interval_ms)
            .ok_or_raise(|| IcebergError::new("retention overflow"))?;
        ensure!(
            by_age.max(by_count) > consumer_lifetime_ms.max(stage_to_outcome_ms),
            IcebergError::new("insufficient remaining snapshot headroom")
        );
        Ok(())
    }
}
pub fn validate_managed_schema(schema: &Value) -> Result<()> {
    fn fixed(v: &Value) -> bool {
        match v {
            Value::String(s) => s == "fixed" || s.starts_with("fixed["),
            Value::Array(a) => a.iter().any(fixed),
            Value::Object(o) => o.iter().any(|(k, v)| k != "name" && k != "doc" && fixed(v)),
            _ => false,
        }
    }
    ensure!(
        !fixed(schema),
        IcebergError::new("AWS managed compaction excludes fixed types in v2 and v3")
    );
    Ok(())
}
