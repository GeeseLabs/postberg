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

//! Persistent generation barrier for the single publication sequencer.
//! All progress is in the protected checkpoint store, never in local index state.
use exn::OptionExt;
use exn::bail;
use exn::ensure;
use serde::Deserialize;
use serde::Serialize;

use crate::EngineError;
use crate::Result;
use crate::checkpoint::Binding;
use crate::checkpoint::Checkpoint;
use crate::checkpoint::Hash;
use crate::checkpoint::TableCheckpoint;
use crate::checkpoint::View;

/// Wire format shared with the backfill cursor. None is an empty prefix or EOF.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PartialCoverage {
    pub committed_pk: Option<Vec<u8>>,
    pub committed_cut_lsn: u64,
    pub mandatory_future_scan_obligation: bool,
    pub reset_generation: u64,
    pub membership_epoch: u64,
    pub complete: bool,
}

impl From<crate::backfill::PartialCoverageDescriptor> for PartialCoverage {
    fn from(d: crate::backfill::PartialCoverageDescriptor) -> Self {
        Self {
            committed_pk: d.committed_pk.map(|k| k.0),
            committed_cut_lsn: d.committed_cut_lsn.0,
            mandatory_future_scan_obligation: d.mandatory_future_scan_obligation,
            reset_generation: d.reset_generation,
            membership_epoch: d.membership_epoch,
            complete: d.complete,
        }
    }
}

impl From<PartialCoverage> for crate::backfill::PartialCoverageDescriptor {
    fn from(c: PartialCoverage) -> Self {
        Self {
            committed_pk: c.committed_pk.map(crate::backfill::EncodedPkKey),
            committed_cut_lsn: crate::backfill::Lsn(c.committed_cut_lsn),
            mandatory_future_scan_obligation: c.mandatory_future_scan_obligation,
            reset_generation: c.reset_generation,
            membership_epoch: c.membership_epoch,
            complete: c.complete,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Generation {
    Serving {
        shadow: String,
    },
    Building {
        primary: String,
    },
    Draining {
        shadow: String,
        k: u64,
    },
    CatchingUp {
        primary: String,
        k: u64,
    },
    Frozen {
        intent: String,
        k: u64,
        primary: bool,
    },
    Active {
        resume_after: u64,
        index_generation: u64,
    },
    Retired {
        through: u64,
    },
}

impl PartialCoverage {
    pub(crate) fn validate_successor(&self, t: &TableCheckpoint) -> Result<()> {
        let p = self;
        ensure!(
            p.complete != p.mandatory_future_scan_obligation
                && (!p.complete || p.committed_pk.is_none())
                && p.membership_epoch == t.binding.membership_epoch
                && p.reset_generation == t.reset_generation
                && p.committed_cut_lsn >= t.covered_through_lsn
                && (t.permits(p.committed_cut_lsn)
                    || matches!(t.generation,Some(Generation::Active{resume_after,..}) if p.committed_cut_lsn==resume_after)),
            EngineError::new("invalid coverage")
        );
        if !p.complete {
            ensure!(
                !t.primary(),
                EngineError::new("cannot truncate live coverage")
            );
            if let Some(old) = &t.partial_coverage {
                ensure!(
                    !old.complete
                        && (old.reset_generation != p.reset_generation
                            || p.committed_pk >= old.committed_pk),
                    EngineError::new("prefix regression")
                );
            }
        }
        Ok(())
    }
}
impl TableCheckpoint {
    pub fn is_initial_building(&self) -> bool {
        matches!(&self.generation, Some(Generation::Building { primary }) if primary.is_empty())
    }
    pub fn is_serving_complete(&self) -> bool {
        matches!(self.generation, None | Some(Generation::Active { .. }))
            && self.last_snapshot_id != 0
            && self.partial_coverage.as_ref().is_none_or(|p| p.complete)
    }
    pub(crate) fn participates(&self) -> bool {
        !matches!(self.generation, Some(Generation::Retired { .. }))
    }
    pub(crate) fn primary(&self) -> bool {
        matches!(
            self.generation,
            None | Some(
                Generation::Frozen { primary: true, .. }
                    | Generation::Serving { .. }
                    | Generation::Draining { .. }
                    | Generation::Active { .. }
            )
        )
    }
    pub(crate) fn permits(&self, lsn: u64) -> bool {
        match self.generation {
            Some(Generation::Frozen { .. } | Generation::Retired { .. }) => false,
            Some(Generation::Draining { k, .. } | Generation::CatchingUp { k, .. }) => lsn <= k,
            Some(Generation::Active { resume_after, .. }) => lsn > resume_after,
            _ => true,
        }
    }
    pub fn required_lsn(&self) -> u64 {
        self.partial_coverage
            .as_ref()
            .filter(|p| !p.complete)
            .map_or(self.covered_through_lsn, |p| {
                if self.last_snapshot_id == 0 {
                    p.committed_cut_lsn
                } else {
                    p.committed_cut_lsn.min(self.covered_through_lsn)
                }
            })
    }
}

/// First and last complete transaction end LSNs of an irrevocable batch.
#[derive(Clone, Copy, Debug)]
pub struct BatchRange {
    pub first: u64,
    pub last: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct GenerationHead {
    pub binding: Binding,
    pub snapshot: u64,
    pub index_generation: u64,
    pub dictionary: Option<Hash>,
}
impl From<&TableCheckpoint> for GenerationHead {
    fn from(t: &TableCheckpoint) -> Self {
        Self {
            binding: t.binding.clone(),
            snapshot: t.last_snapshot_id,
            index_generation: t.dict_generation,
            dictionary: t.dictionary,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Promotion {
    pub previous: GenerationHead,
    pub successor: GenerationHead,
    pub k: u64,
    pub activation_request: Vec<u8>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Activation {
    /// Authoritative proof of the exact successor, including its activation ID.
    Activated,
    /// Includes a negative read, transport error or conditional conflict without proof.
    Unknown,
}
pub trait ActivationTarget {
    /// Conditionally replace the exact previous head, or prove this exact activation
    /// already succeeded. Every retry must use the identical request and fence.
    fn activate(&self, intent: &Promotion) -> Result<Activation>;
}
fn pair<'a>(v: &'a View, a: &str, b: &str) -> Result<(&'a TableCheckpoint, &'a TableCheckpoint)> {
    Ok((
        v.tables
            .get(a)
            .ok_or_raise(|| EngineError::new("missing serving generation"))?,
        v.tables
            .get(b)
            .ok_or_raise(|| EngineError::new("missing shadow generation"))?,
    ))
}
impl Checkpoint {
    /// Register (or resume) a fresh table in a non-primary `Building` generation
    /// so multi-chunk initial backfill can atomically commit intermediate
    /// `PartialCoverage` cursors before activating the table for `postberg run`.
    pub fn begin_initial_backfill(&self, binding: Binding, start: u64) -> Result<TableCheckpoint> {
        let key = binding.key();
        let key_out = key.clone();
        self.change(move |v, _| {
            if let Some(existing) = v.tables.get(&key) {
                if existing.is_initial_building()
                    && existing.last_snapshot_id == 0
                    && existing.binding.table_uuid.is_empty()
                    && existing.binding.source_relation_incarnation
                        == binding.source_relation_incarnation
                    && existing.binding.destination_generation == binding.destination_generation
                    && existing.binding.target_ref == binding.target_ref
                {
                    let t = v.tables.get_mut(&key).unwrap();
                    t.binding = binding.clone();
                    t.covered_through_lsn = t.covered_through_lsn.max(start);
                    if let Some(p) = t.partial_coverage.as_mut() {
                        p.committed_cut_lsn = p.committed_cut_lsn.max(start);
                        p.membership_epoch = binding.membership_epoch;
                    }
                    return Ok(());
                }
                ensure!(
                    existing.binding == binding,
                    EngineError::new("table binding changed")
                );
                if matches!(existing.generation, Some(Generation::Building { .. })) {
                    return Ok(());
                }
                ensure!(
                    existing.last_snapshot_id == 0 && !v.busy(&key),
                    EngineError::new(
                        "table already initialized; use begin_resync for shadow backfill"
                    )
                );
                let t = v.tables.get_mut(&key).unwrap();
                t.covered_through_lsn = t.covered_through_lsn.max(start);
                t.generation = Some(Generation::Building {
                    primary: String::new(),
                });
                t.partial_coverage = Some(PartialCoverage {
                    committed_pk: None,
                    committed_cut_lsn: t.covered_through_lsn,
                    mandatory_future_scan_obligation: true,
                    reset_generation: t.reset_generation,
                    membership_epoch: binding.membership_epoch,
                    complete: false,
                });
                return Ok(());
            }
            let mut b = TableCheckpoint::empty(binding.clone());
            b.covered_through_lsn = start;
            b.generation = Some(Generation::Building {
                primary: String::new(),
            });
            b.partial_coverage = Some(PartialCoverage {
                committed_pk: None,
                committed_cut_lsn: start,
                mandatory_future_scan_obligation: true,
                reset_generation: 0,
                membership_epoch: binding.membership_epoch,
                complete: false,
            });
            v.tables.insert(key.clone(), b);
            Ok(())
        })?;
        self.table(&key_out)
            .ok_or_raise(|| EngineError::new("missing building table checkpoint"))
    }

    /// Promote a completed initial-backfill `Building` table to a serving
    /// primary generation so `postberg run` can immediately adopt and stream it.
    pub fn complete_initial_backfill(&self, key: String, cut_lsn: u64) -> Result<()> {
        let store = self.store_arc();
        self.change(move |v, _| {
            let t = v
                .tables
                .get_mut(&key)
                .ok_or_raise(|| EngineError::new("missing building table"))?;
            ensure!(
                t.last_snapshot_id != 0 && t.partial_coverage.as_ref().is_some_and(|p| p.complete),
                EngineError::new("backfill coverage is not complete")
            );
            if matches!(&t.generation, Some(Generation::Building { primary }) if primary.is_empty())
            {
                t.generation = None;
            }
            t.covered_through_lsn = t.covered_through_lsn.max(cut_lsn);
            if v.root.checkpointed_lsn == 0 {
                let slot = Checkpoint::load_slot_record(&*store, &v.root.slot_incarnation_sha256)?;
                let all_ready = !slot.tables.is_empty()
                    && slot.tables.values().all(|oid| {
                        v.tables.values().any(|tbl| {
                            tbl.binding.source_relation_incarnation.table_oid == *oid
                                && tbl.is_serving_complete()
                        })
                    });
                if all_ready {
                    let min_cov = v
                        .tables
                        .values()
                        .filter(|t| t.participates())
                        .map(|t| t.covered_through_lsn)
                        .min()
                        .unwrap_or(0);
                    if min_cov >= slot.creation_consistent_point_lsn && min_cov > 0 {
                        v.root.checkpointed_lsn = min_cov;
                    }
                }
            }
            Ok(())
        })?;
        Ok(())
    }

    /// Register the shadow before any staging. Its initial replay requirement
    /// must already be protected by the source slot.
    pub fn begin_resync(&self, primary: String, shadow: Binding, start: u64) -> Result<()> {
        self.change(move |v, retry| {
            let key = shadow.key();
            let a = v
                .tables
                .get(&primary)
                .ok_or_raise(|| EngineError::new("missing primary"))?;
            if retry
                && matches!(&a.generation,Some(Generation::Serving{shadow}) if shadow==&key)
                && v.tables.get(&key).is_some_and(|b| b.binding == shadow)
            {
                return Ok(());
            }
            ensure!(
                matches!(a.generation, None | Some(Generation::Active { .. }))
                    && a.last_snapshot_id != 0
                    && a.partial_coverage.as_ref().is_none_or(|p| p.complete)
                    && !v.busy(&primary),
                EngineError::new("primary not ready")
            );
            ensure!(
                a.binding.source_relation_incarnation == shadow.source_relation_incarnation
                    && shadow.destination_generation > a.binding.destination_generation
                    && a.binding.activation_id != shadow.activation_id
                    && !shadow.activation_id.is_empty()
                    && !shadow.table_uuid.is_empty()
                    && !shadow.target_ref.is_empty()
                    && !v.tables.contains_key(&key),
                EngineError::new("invalid generation binding")
            );
            ensure!(
                start >= v.root.checkpointed_lsn,
                EngineError::new("shadow needs released WAL")
            );
            let mut b = TableCheckpoint::empty(shadow.clone());
            b.covered_through_lsn = start;
            b.generation = Some(Generation::Building {
                primary: primary.clone(),
            });
            b.partial_coverage = Some(PartialCoverage {
                committed_pk: None,
                committed_cut_lsn: start,
                mandatory_future_scan_obligation: true,
                reset_generation: 0,
                membership_epoch: shadow.membership_epoch,
                complete: false,
            });
            v.tables.get_mut(&primary).unwrap().generation = Some(Generation::Serving {
                shadow: key.clone(),
            });
            v.tables.insert(key, b);
            Ok(())
        })?;
        Ok(())
    }
    /// The sequencer supplies completed Commit/StreamCommit boundaries and all
    /// irrevocable batches under its admission lock. Already prepared batches
    /// must finish before the barrier can be installed.
    pub fn fence_cutover(
        &self,
        primary: String,
        shadow: String,
        k: u64,
        ends: &[u64],
        batches: &[BatchRange],
    ) -> Result<()> {
        ensure!(
            k > 0 && ends.contains(&k),
            EngineError::new("K is not a complete transaction boundary")
        );
        for b in batches {
            ensure!(b.first <= b.last, EngineError::new("inverted batch"));
            ensure!(
                !(b.first <= k && b.last > k),
                EngineError::new("batch straddles K")
            );
            ensure!(b.last <= k, EngineError::new("admitted batch beyond K"));
        }
        self.change(move |v, _| {
            let (a, b) = pair(v, &primary, &shadow)?;
            let left = Generation::Draining {
                shadow: shadow.clone(),
                k,
            };
            let right = Generation::CatchingUp {
                primary: primary.clone(),
                k,
            };
            if a.generation.as_ref() == Some(&left) && b.generation.as_ref() == Some(&right) {
                return Ok(());
            }
            ensure!(
                a.generation
                    == Some(Generation::Serving {
                        shadow: shadow.clone()
                    })
                    && b.generation
                        == Some(Generation::Building {
                            primary: primary.clone()
                        }),
                EngineError::new("unpaired generations")
            );
            for t in [a, b] {
                ensure!(
                    !v.busy(&t.binding.key())
                        && t.covered_through_lsn.max(t.last_data_lsn) <= k
                        && v.root.checkpointed_lsn <= k,
                    EngineError::new("drain outstanding batches before fencing")
                );
            }
            v.tables.get_mut(&primary).unwrap().generation = Some(left);
            v.tables.get_mut(&shadow).unwrap().generation = Some(right);
            Ok(())
        })?;
        Ok(())
    }
    /// Certify an already durable snapshot or an idle interval after all its
    /// obligations have been discharged. Compare the full predecessor on CAS.
    pub fn record_coverage(&self, prior: TableCheckpoint, p: PartialCoverage) -> Result<()> {
        self.change(move |v, retry| {
            let key = prior.binding.key();
            let t = v
                .tables
                .get(&key)
                .ok_or_raise(|| EngineError::new("missing generation"))?;
            if retry && t.partial_coverage.as_ref() == Some(&p) {
                return Ok(());
            }
            ensure!(
                v.root.effective_table(t) == prior && !v.busy(&key) && t.last_snapshot_id != 0,
                EngineError::new("stale or unpublished coverage")
            );
            p.validate_successor(&prior)?;
            let t = v.tables.get_mut(&key).unwrap();
            t.covered_through_lsn = p.committed_cut_lsn;
            t.partial_coverage = Some(p.clone());
            Ok(())
        })?;
        Ok(())
    }
    pub fn prepare_promotion(
        &self,
        primary: &str,
        shadow: &str,
        request: Vec<u8>,
    ) -> Result<String> {
        ensure!(
            !request.is_empty(),
            EngineError::new("empty activation request")
        );
        let a = self
            .table(primary)
            .ok_or_raise(|| EngineError::new("missing primary"))?;
        let b = self
            .table(shadow)
            .ok_or_raise(|| EngineError::new("missing shadow"))?;
        let Some(Generation::Draining { shadow: ref key, k }) = a.generation else {
            bail!(EngineError::new("not draining"))
        };
        ensure!(
            key == shadow
                && b.generation
                    == Some(Generation::CatchingUp {
                        primary: primary.into(),
                        k
                    }),
            EngineError::new("cut mismatch")
        );
        for t in [&a, &b] {
            ensure!(
                t.last_snapshot_id != 0
                    && t.covered_through_lsn == k
                    && t.last_data_lsn <= k
                    && t.partial_coverage
                        .as_ref()
                        .is_none_or(|p| p.complete && !p.mandatory_future_scan_obligation),
                EngineError::new("incomplete generation")
            );
        }
        let promotion = Promotion {
            previous: (&a).into(),
            successor: (&b).into(),
            k,
            activation_request: request,
        };
        self.persist_promotion(a, b, promotion)
    }
    /// Recovery uses the same operation. No fallback to the old writer is legal
    /// after PREPARED, including on a timeout followed by a negative read.
    pub fn resolve_promotion(&self, id: &str, target: &dyn ActivationTarget) -> Result<Activation> {
        let (p, sha) = self.load_promotion(id)?;
        if self.activate_guarded(target, &p)? == Activation::Unknown {
            return Ok(Activation::Unknown);
        }
        let id = id.to_owned();
        self.change(move |v, retry| {
            let old = p.previous.binding.key();
            let new = p.successor.binding.key();
            let (a, b) = pair(v, &old, &new)?;
            let active = Generation::Active {
                resume_after: p.k,
                index_generation: p.successor.index_generation,
            };
            if retry && b.generation.as_ref() == Some(&active) {
                return Ok(());
            }
            let frozen = |primary| Generation::Frozen {
                intent: id.clone(),
                k: p.k,
                primary,
            };
            ensure!(
                a.generation.as_ref() == Some(&frozen(true))
                    && b.generation.as_ref() == Some(&frozen(false))
                    && GenerationHead::from(a) == p.previous
                    && GenerationHead::from(b) == p.successor,
                EngineError::new("promotion predecessor changed")
            );
            ensure!(
                v.intents.remove(&id) == Some(sha),
                EngineError::new("lost promotion")
            );
            v.retire(&id);
            v.tables.get_mut(&old).unwrap().generation = Some(Generation::Retired { through: p.k });
            v.tables.get_mut(&new).unwrap().generation = Some(active);
            Ok(())
        })?;
        Ok(Activation::Activated)
    }
    /// Caller must have drained external recovery/reader leases too.
    pub fn retire_generation(&self, key: String, external_drained: bool) -> Result<()> {
        ensure!(
            external_drained,
            EngineError::new("recovery leases outstanding")
        );
        self.change(move |v, retry| {
            if retry && !v.tables.contains_key(&key) {
                return Ok(());
            }
            ensure!(
                v.tables
                    .get(&key)
                    .is_some_and(|t| matches!(t.generation, Some(Generation::Retired { .. })))
                    && !v.generation_leased(&key),
                EngineError::new("generation still needed")
            );
            v.tables.remove(&key);
            v.retire(&format!("generation-{key}"));
            Ok(())
        })?;
        Ok(())
    }
}
