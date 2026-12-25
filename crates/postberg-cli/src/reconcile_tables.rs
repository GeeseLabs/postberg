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

//! Plan only. The caller supplies one live binding per source name and retains
//! ownership of checkpoint fencing and all storage operations.
use std::collections::BTreeMap;
use std::collections::BTreeSet;

use postberg_engine::checkpoint::TableCheckpoint;
use postberg_engine::cutover::Generation;
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableState {
    Backfilling,
    Cutover,
    Active,
    Retired,
}

impl TableState {
    /// Prefer the shadow checkpoint if both generations are available.
    pub fn from_checkpoint(table: &TableCheckpoint) -> Self {
        Self::classify(
            table.generation.as_ref(),
            table.partial_coverage.as_ref().map(|p| p.complete),
        )
    }

    fn classify(generation: Option<&Generation>, complete: Option<bool>) -> Self {
        match generation {
            Some(Generation::Retired { .. }) => Self::Retired,
            Some(
                Generation::Frozen { .. }
                | Generation::Draining { .. }
                | Generation::CatchingUp { .. },
            ) => Self::Cutover,
            Some(Generation::Building { .. }) if complete == Some(true) => Self::Cutover,
            Some(Generation::Serving { .. } | Generation::Building { .. }) => Self::Backfilling,
            _ if complete == Some(false) => Self::Backfilling,
            _ => Self::Active,
        }
    }
}

#[derive(Debug, Default, Serialize, PartialEq, Eq)]
pub struct ReconcilePlan {
    pub to_add: Vec<String>,
    pub to_resume_backfill: Vec<String>,
    pub to_cutover: Vec<String>,
    pub unchanged: Vec<String>,
    /// Stop replication only. Preserve the destination, snapshots and data.
    pub to_remove: Vec<String>,
}

/// Input order and repeated names do not affect execution order. A retired
/// generation has no subscription and re-adding it needs a new binding.
pub fn plan(desired: &[String], current: &BTreeMap<String, TableState>) -> ReconcilePlan {
    let desired: BTreeSet<_> = desired.iter().collect();
    let mut out = ReconcilePlan::default();
    for &name in &desired {
        let group = match current.get(name) {
            None | Some(TableState::Retired) => &mut out.to_add,
            Some(TableState::Backfilling) => &mut out.to_resume_backfill,
            Some(TableState::Cutover) => &mut out.to_cutover,
            Some(TableState::Active) => &mut out.unchanged,
        };
        group.push(name.clone());
    }
    for (name, state) in current {
        if *state != TableState::Retired && !desired.contains(name) {
            out.to_remove.push(name.clone());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_is_ordered_disjoint_and_replayable() {
        let current = BTreeMap::from([
            ("a".into(), TableState::Active),
            ("b".into(), TableState::Backfilling),
            ("c".into(), TableState::Cutover),
            ("d".into(), TableState::Backfilling),
            ("e".into(), TableState::Retired),
            ("f".into(), TableState::Retired),
        ]);
        let mut names = ["z", "a", "b", "z", "c", "f"].map(String::from);
        let result = plan(&names, &current);
        assert_eq!(result.to_add, ["f", "z"]);
        assert_eq!(result.to_resume_backfill, ["b"]);
        assert_eq!(result.to_cutover, ["c"]);
        assert_eq!(result.unchanged, ["a"]);
        assert_eq!(result.to_remove, ["d"]);
        names.reverse();
        assert_eq!(plan(&names, &current), result);
        assert_eq!(plan(&[], &current).to_remove, ["a", "b", "c", "d"]);
        assert_eq!(plan(&[], &BTreeMap::new()), ReconcilePlan::default());
    }

    #[test]
    fn generation_and_coverage_determine_next_step() {
        let building = Generation::Building {
            primary: "p".into(),
        };
        assert_eq!(
            TableState::classify(Some(&building), None),
            TableState::Backfilling
        );
        assert_eq!(
            TableState::classify(Some(&building), Some(true)),
            TableState::Cutover
        );
        assert_eq!(
            TableState::classify(None, Some(false)),
            TableState::Backfilling
        );
        assert_eq!(TableState::classify(None, Some(true)), TableState::Active);
        assert_eq!(
            TableState::classify(Some(&Generation::Retired { through: 10 }), None),
            TableState::Retired
        );
        assert_eq!(
            TableState::classify(
                Some(&Generation::Frozen {
                    intent: "i".into(),
                    k: 10,
                    primary: true
                }),
                None
            ),
            TableState::Cutover
        );
    }
}
