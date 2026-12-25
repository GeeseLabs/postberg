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

//! Whole-file scheduling. PK bounds are codec-v1 bytes, never SQL text.
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::BinaryHeap;

use postberg_iceberg::FileStats;
use postberg_iceberg::Tier;

use crate::*;

#[derive(Clone, Copy, Debug)]
pub struct CompactionLimits {
    pub target: u64,
    pub memory: usize,
    pub l0_trigger: usize,
}
impl Default for CompactionLimits {
    fn default() -> Self {
        Self {
            target: 256 << 20,
            memory: memory_budget().compaction,
            l0_trigger: 8,
        }
    }
}
impl CompactionLimits {
    pub fn validate(self) -> Result<()> {
        ensure!(
            (8..=256 << 20).contains(&self.target)
                && (4 << 20..=512 << 20).contains(&self.memory)
                && self.l0_trigger > 0,
            EngineError::new("invalid compaction capacity")
        );
        Ok(())
    }
}
#[derive(Debug, Clone, Copy, Default, PartialOrd, Ord, PartialEq, Eq)]
pub struct Debt {
    pub oversized: usize,
    pub dead_bytes: u128,
    pub l0: usize,
    pub overlap: u64,
    pub l1: usize,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Class {
    O,
    A,
    B,
    C,
}
#[derive(Debug, Clone)]
pub struct Selection {
    pub class: Class,
    pub inputs: BTreeSet<u32>,
    pub promote: bool,
    pub composite: bool,
    pub tier: Tier,
}
fn stat(s: &State, id: u32) -> &FileStats {
    static EMPTY: std::sync::LazyLock<FileStats> = std::sync::LazyLock::new(FileStats::default);
    s.stats.get(&id).unwrap_or(&EMPTY)
}
// At each hot start, count pairs in the active set less the pairs
// already counted at the previous hot start that are still active.
// Expire strictly before the start, so touching endpoints overlap.
fn overlap<'a>(ranges: impl Iterator<Item = &'a FileStats>, limit: usize) -> u64 {
    let mut starts = ranges.collect::<Vec<_>>();
    starts.sort_unstable_by_key(|f| &f.min_pk);
    let mut ends = BinaryHeap::new();
    let mut last = None;
    let mut previous = 0;
    let mut pairs = 0;
    let choose = |n: u64| n * n.saturating_sub(1) / 2;
    for (i, f) in starts.into_iter().enumerate() {
        while let Some(&Reverse((end, j))) = ends.peek() {
            if end >= &f.min_pk {
                break;
            }
            ends.pop();
            if last.is_some_and(|l| j <= l) {
                previous -= 1;
            }
        }
        ends.push(Reverse((&f.max_pk, i)));
        if ends.len() > limit {
            let n = ends.len() as u64;
            pairs += choose(n) - choose(previous);
            previous = n;
            last = Some(i);
        }
    }
    pairs
}
pub fn debt(s: &State, limits: CompactionLimits) -> Debt {
    let mut debt = Debt::default();
    let mut l2 = vec![];
    for (&id, f) in &s.files {
        let stats = stat(s, id);
        debt.oversized += usize::from(f.size > limits.target);
        if f.count > 0 && stats.deleted.saturating_mul(4) >= f.count {
            debt.dead_bytes += (f.size as u128 * stats.deleted as u128).div_ceil(f.count as u128);
        }
        match stats.tier {
            Tier::L0 => debt.l0 += 1,
            Tier::L1 => debt.l1 += 1,
            Tier::L2 => l2.push(stats),
        }
    }
    debt.overlap = overlap(l2.into_iter(), 4);
    debt
}
fn file_descriptors(s: &State, id: u32) -> BTreeSet<(&str, usize)> {
    let f = &s.files[&id];
    f.delete
        .iter()
        .chain(s.additional_positions.get(&f.path).into_iter().flatten())
        .map(|d| (d.path.as_str(), d.offset))
        .collect()
}

fn sparse_class_b_group(
    s: &State,
    l: CompactionLimits,
    seed: u32,
    holders: &BTreeMap<(&str, usize), BTreeSet<u32>>,
    current_l2_overlap: u64,
) -> Option<Selection> {
    let descs = file_descriptors(s, seed);
    if descs.is_empty() {
        return Some(Selection {
            class: Class::B,
            inputs: [seed].into(),
            tier: stat(s, seed).tier,
            promote: false,
            composite: false,
        });
    }
    let max_files = (l.memory / (512 << 10)).clamp(2, 16);
    let max_bytes = u128::from(l.target);
    let total_bytes =
        |set: &BTreeSet<u32>| -> u128 { set.iter().map(|id| u128::from(s.files[id].size)).sum() };
    let batch_cap = ((l.memory / 16).max(1) as u128).min(u128::from(l.target));
    let debt_safe = |set: &BTreeSet<u32>| -> Option<Tier> {
        let bytes = total_bytes(set);
        if set.len() > max_files || bytes > max_bytes {
            return None;
        }
        let has_l2 = set.iter().any(|id| stat(s, *id).tier == Tier::L2);
        let tier = if has_l2 { Tier::L2 } else { Tier::L1 };
        let l0_in = set
            .iter()
            .filter(|id| stat(s, **id).tier == Tier::L0)
            .count();
        let l1_in = set
            .iter()
            .filter(|id| stat(s, **id).tier == Tier::L1)
            .count();
        let live_rows: u128 = set
            .iter()
            .map(|id| u128::from(s.files[id].count.saturating_sub(stat(s, *id).deleted)))
            .sum();
        let min_typed_bytes = bytes.max(live_rows.saturating_mul(128));
        let out_count = usize::try_from(min_typed_bytes.div_ceil(batch_cap).max(1)).ok()?;
        if tier == Tier::L1 && l0_in == 0 && out_count > l1_in {
            return None;
        }
        // For sparse L2 rewrites across disjoint PK ranges, compressed sizes
        // cannot reliably predict exact writer flush boundaries across
        // intervening ranges. Permit bounded speculative execution here and
        // enforce the exact physical L2-overlap debt guard in compact::finish()
        // (returning NoDebtProgress when physical outputs fail to reduce debt).
        let _ = current_l2_overlap;
        Some(tier)
    };

    let mut feasible = descs
        .iter()
        .filter_map(|d| {
            let h = holders.get(d)?;
            if h.len() <= max_files
                && h.iter().all(|id| s.files[id].size <= l.target)
                && total_bytes(h) <= max_bytes
            {
                Some((h.len(), total_bytes(h), h))
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    feasible.sort_by_key(|(len, bytes, _)| (*len, *bytes));

    let mut group = BTreeSet::from([seed]);
    for (_, _, h) in feasible {
        let mut candidate = group.clone();
        candidate.extend(h.iter().copied());
        if debt_safe(&candidate).is_some() {
            group = candidate;
        }
    }

    let retired = descs
        .iter()
        .filter(|d| holders.get(*d).is_some_and(|h| h.is_subset(&group)))
        .count();
    if retired == 0 {
        return None;
    }
    let tier = debt_safe(&group)?;
    Some(Selection {
        class: Class::B,
        inputs: group,
        tier,
        promote: false,
        composite: false,
    })
}

pub fn candidates(s: &State, l: CompactionLimits) -> Vec<Selection> {
    let mut jobs = vec![];
    let mut minor = vec![];
    let mut major = vec![];
    let mut oldest = s.files.keys().copied().collect::<Vec<_>>();
    oldest.sort_by_key(|id| (s.files[id].file_sequence_number, *id));
    let mut holders = BTreeMap::<(&str, usize), BTreeSet<u32>>::new();
    for (&id, f) in &s.files {
        for d in f
            .delete
            .iter()
            .chain(s.additional_positions.get(&f.path).into_iter().flatten())
        {
            holders
                .entry((d.path.as_str(), d.offset))
                .or_default()
                .insert(id);
        }
    }
    let current_l2_overlap = overlap(
        s.files
            .keys()
            .copied()
            .filter(|id| stat(s, *id).tier == Tier::L2)
            .map(|id| stat(s, id)),
        4,
    );
    let mut sum = 0u128;
    let mut l1 = 0;
    let mut dirty = false;
    for id in oldest {
        let f = &s.files[&id];
        let st = stat(s, id);
        if f.size > l.target {
            return vec![Selection {
                class: Class::O,
                inputs: [id].into(),
                tier: st.tier,
                promote: false,
                composite: false,
            }];
        }
        if st.tier == Tier::L0 {
            minor.push(id);
            sum += f.size as u128;
            continue;
        }
        if !dirty {
            if f.count > 0 && st.deleted * 4 >= f.count {
                jobs.push(Selection {
                    class: Class::B,
                    inputs: [id].into(),
                    tier: st.tier,
                    promote: false,
                    composite: false,
                });
                dirty = true;
            } else if st.dv_count >= 64
                && let Some(selection) =
                    sparse_class_b_group(s, l, id, &holders, current_l2_overlap)
            {
                jobs.push(selection);
                dirty = true;
            }
        }
        l1 += usize::from(st.tier == Tier::L1);
        major.push(id);
    }
    if minor.len() >= l.l0_trigger || sum >= u128::from(l.target / 4) {
        let large = minor.iter().find(|id| s.files[id].size >= l.target / 8);
        let mut bytes = 0;
        let inputs: BTreeSet<u32> = if let Some(&id) = large {
            [id].into()
        } else {
            minor
                .iter()
                .copied()
                .take((l.memory / (512 << 10)).min(16))
                .take_while(|id| {
                    bytes += s.files[id].size;
                    bytes <= l.target / 2
                })
                .collect()
        };
        if large.is_some() || inputs.len() >= 2 || inputs.iter().any(|id| stat(s, *id).deleted > 0)
        {
            jobs.push(Selection {
                class: Class::A,
                inputs,
                tier: Tier::L1,
                promote: large.is_some(),
                composite: false,
            });
        }
    }
    // Connected components include every L2 interval intersecting the
    // output span. No split can introduce overlap with a surviving L2.
    major.sort_by_key(|id| &stat(s, *id).min_pk);
    let mut start = 0;
    while start < major.len() {
        let mut end = start + 1;
        let mut max = &stat(s, major[start]).max_pk;
        while end < major.len() && &stat(s, major[end]).min_pk <= max {
            max = max.max(&stat(s, major[end]).max_pk);
            end += 1;
        }
        let group = &major[start..end];
        let ranges = |tier| {
            group
                .iter()
                .map(|id| stat(s, *id))
                .filter(move |st| st.tier == tier)
        };
        if (l1 >= 8 && ranges(Tier::L1).next().is_some())
            || overlap(ranges(Tier::L1), 3) > 0
            || overlap(ranges(Tier::L2), 4) > 0
        {
            let bytes = group
                .iter()
                .map(|id| s.files[id].size as u128)
                .sum::<u128>();
            jobs.push(Selection {
                class: Class::C,
                inputs: group.iter().copied().collect(),
                tier: Tier::L2,
                promote: false,
                composite: bytes > 2 * l.target as u128,
            });
            break;
        }
        start = end;
    }
    jobs
}
