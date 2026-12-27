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

//! Deterministic physical health watermarks emitted in Iceberg `Snapshot.summary`
//! so serverless maintenance workers (e.g. GooseFlow Auto-Optimize) can evaluate
//! compaction and DV-folding debt from `metadata.json` alone with zero manifest I/O.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use serde_json::Map;
use serde_json::Value;

use crate::State;
use crate::Tier;

/// Data files strictly smaller than 64 MiB count toward `goose.small_data_files`.
pub const SMALL_DATA_FILE_BYTES: u64 = 64 << 20;

/// Snapshot summary key recording the count of small live data files (`< 64 MiB`).
pub const HEALTH_SMALL_DATA_FILES_PROP: &str = goose_iceberg_spec::SUMMARY_SMALL_DATA_FILES;

/// Snapshot summary key recording the distinct count of live Puffin DV files.
pub const HEALTH_PUFFIN_DV_FILES_PROP: &str = goose_iceberg_spec::SUMMARY_PUFFIN_DV_FILES;

/// Snapshot summary key recording the deleted-row ratio (`0.000000`..=`1.000000`).
pub const HEALTH_DELETE_ROW_RATIO_PROP: &str = goose_iceberg_spec::SUMMARY_DELETE_ROW_RATIO;

/// Snapshot summary key recording bytes in unclustered (`L0`/`L1`) or overlapping `L2` files.
pub const HEALTH_UNCLUSTERED_BYTES_PROP: &str = goose_iceberg_spec::SUMMARY_UNCLUSTERED_BYTES;

const RATIO_SCALE: u128 = 1_000_000;

/// Deterministic physical health summary derived purely from in-memory table `State`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PhysicalHealthSummary {
    pub small_data_files: u64,
    pub puffin_dv_files: u64,
    /// Deleted-row ratio scaled by `1_000_000` (`0..=1_000_000`), half-up rounded.
    pub delete_row_ratio_micros: u32,
    pub unclustered_bytes: u64,
}

impl PhysicalHealthSummary {
    /// Formats `delete_row_ratio_micros` as a fixed 6-decimal ratio (`0.000000`..=`1.000000`).
    pub fn delete_row_ratio_string(&self) -> String {
        let clamped = self.delete_row_ratio_micros.min(RATIO_SCALE as u32);
        format!("{}.{:06}", clamped / 1_000_000, clamped % 1_000_000)
    }

    /// Writes all four `goose.*` physical health watermarks into an Iceberg `Snapshot.summary` map.
    pub fn write_to_summary(&self, summary: &mut Map<String, Value>) {
        summary.insert(
            HEALTH_SMALL_DATA_FILES_PROP.to_owned(),
            Value::String(self.small_data_files.to_string()),
        );
        summary.insert(
            HEALTH_PUFFIN_DV_FILES_PROP.to_owned(),
            Value::String(self.puffin_dv_files.to_string()),
        );
        summary.insert(
            HEALTH_DELETE_ROW_RATIO_PROP.to_owned(),
            Value::String(self.delete_row_ratio_string()),
        );
        summary.insert(
            HEALTH_UNCLUSTERED_BYTES_PROP.to_owned(),
            Value::String(self.unclustered_bytes.to_string()),
        );
    }
}

/// Computes deterministic physical health watermarks from Postberg's live table `State`.
pub fn compute_physical_health(s: &State) -> PhysicalHealthSummary {
    let mut small_data_files = 0u64;
    let mut puffin_paths = BTreeSet::<&str>::new();
    let mut total_rows = 0u128;
    let mut deleted_rows = 0u128;
    let mut v2_fallback_per_file = 0u128;
    let mut v2_fallback_unique = BTreeMap::<&str, u64>::new();
    let mut unclustered_bytes = 0u64;
    let mut l2_bounded: Vec<(&[u8], &[u8], u64)> = Vec::new();

    for (&id, file) in &s.files {
        if file.size < SMALL_DATA_FILE_BYTES {
            small_data_files = small_data_files.saturating_add(1);
        }
        if let Some(del) = &file.delete
            && del.length != 0
        {
            puffin_paths.insert(del.path.as_str());
        }

        total_rows = total_rows.saturating_add(u128::from(file.count));
        let stats = s.stats.get(&id);
        match stats {
            Some(st) if st.deleted > 0 || st.dv_count > 0 => {
                deleted_rows = deleted_rows.saturating_add(u128::from(st.deleted.min(file.count)));
            }
            _ => match &file.delete {
                Some(del) if del.length != 0 => {
                    deleted_rows =
                        deleted_rows.saturating_add(u128::from(del.count.min(file.count)));
                }
                _ => {
                    let mut v2_sum = 0u64;
                    for del in file
                        .delete
                        .iter()
                        .chain(s.additional_positions.get(&file.path).into_iter().flatten())
                    {
                        v2_sum = v2_sum.saturating_add(del.count);
                        v2_fallback_unique
                            .entry(del.path.as_str())
                            .and_modify(|c| *c = (*c).max(del.count))
                            .or_insert(del.count);
                    }
                    v2_fallback_per_file =
                        v2_fallback_per_file.saturating_add(u128::from(v2_sum.min(file.count)));
                }
            },
        }

        match stats {
            Some(st) if st.tier == Tier::L2 => {
                if st.min_pk.is_empty() || st.max_pk.is_empty() || st.min_pk > st.max_pk {
                    unclustered_bytes = unclustered_bytes.saturating_add(file.size);
                } else {
                    l2_bounded.push((st.min_pk.as_slice(), st.max_pk.as_slice(), file.size));
                }
            }
            _ => {
                unclustered_bytes = unclustered_bytes.saturating_add(file.size);
            }
        }
    }

    let v2_unique_sum = v2_fallback_unique
        .values()
        .fold(0u128, |acc, &c| acc.saturating_add(u128::from(c)));
    deleted_rows = deleted_rows
        .saturating_add(v2_fallback_per_file.min(v2_unique_sum))
        .min(total_rows);

    // Mark every L2 file whose [min_pk, max_pk] interval overlaps (including touching endpoints)
    // another L2 file; matches `postberg_engine::tier::overlap` boundary semantics.
    l2_bounded.sort_unstable_by(|a, b| a.0.cmp(b.0).then_with(|| a.1.cmp(b.1)));
    let mut overlapped = vec![false; l2_bounded.len()];
    let mut max_end: Option<(&[u8], usize)> = None;
    for (idx, &(min_pk, max_pk, _)) in l2_bounded.iter().enumerate() {
        if let Some((prev_max, prev_idx)) = max_end
            && prev_max >= min_pk
        {
            overlapped[idx] = true;
            overlapped[prev_idx] = true;
        }
        if max_end.is_none_or(|(prev_max, _)| max_pk > prev_max) {
            max_end = Some((max_pk, idx));
        }
    }
    for (idx, &(_, _, size)) in l2_bounded.iter().enumerate() {
        if overlapped[idx] {
            unclustered_bytes = unclustered_bytes.saturating_add(size);
        }
    }

    let delete_row_ratio_micros = if total_rows == 0 || deleted_rows == 0 {
        0
    } else {
        let scaled = deleted_rows
            .saturating_mul(RATIO_SCALE)
            .saturating_add(total_rows / 2)
            / total_rows;
        u32::try_from(scaled.min(RATIO_SCALE)).unwrap_or(RATIO_SCALE as u32)
    };

    PhysicalHealthSummary {
        small_data_files,
        puffin_dv_files: u64::try_from(puffin_paths.len()).unwrap_or(u64::MAX),
        delete_row_ratio_micros,
        unclustered_bytes,
    }
}
