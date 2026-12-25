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

//! The sole commit-order linearization point. A cancelled key cannot
//! discharge any table obligation, including another key in the same commit.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;

use exn::OptionExt;
use exn::ensure;
use postberg_engine::checkpoint::CancellationCertificate;
use postberg_engine::checkpoint::CheckpointRoot;

use crate::error::CliError;
use crate::error::Result;
use crate::error::from_exn;

struct Interval {
    start: u64,
    end: u64,
    lsn: u64,
    pending: BTreeSet<u32>,
}
#[derive(Default)]
struct ObligationLog {
    spans: VecDeque<Interval>,
}
impl ObligationLog {
    fn compact(&mut self, through: u64) {
        let mut compacted: VecDeque<Interval> = VecDeque::new();
        while let Some(span) = self.spans.pop_front() {
            if span.pending.is_empty()
                && let Some(last) = compacted.back_mut()
                && last.pending.is_empty()
                && (last.lsn <= through) == (span.lsn <= through)
            {
                last.end = span.end;
                last.lsn = span.lsn;
            } else {
                compacted.push_back(span);
            }
        }
        self.spans = compacted;
    }
}
pub struct Sequencer {
    log: ObligationLog,
    pub certificates: BTreeMap<String, (CancellationCertificate, postberg_engine::Credits)>,
    pub certificate_bytes: usize,
    pub commit_seq: u64,
    pub candidate_lsn: u64,
    pub checkpointed_lsn: u64,
    pub feedback_lsn: u64,
    last_end: u64,
    replay_barrier: u64,
    version: u64,
    epoch: u64,
}
impl Sequencer {
    pub fn new(lsn: u64, root: Option<&CheckpointRoot>) -> Self {
        Self {
            log: Default::default(),
            certificates: BTreeMap::new(),
            certificate_bytes: 0,
            commit_seq: 0,
            candidate_lsn: lsn,
            checkpointed_lsn: lsn,
            feedback_lsn: 0,
            last_end: lsn,
            replay_barrier: 0,
            version: root.map_or(0, |r| r.checkpoint_version),
            epoch: root.map_or(0, |r| r.writer_epoch),
        }
    }
    pub fn restore_barrier(&mut self, through: u64) {
        self.replay_barrier = through;
    }
    pub fn needs_drain(&self) -> bool {
        self.log.spans.len() >= 8192
    }
    pub fn seal(&mut self, end: u64, pending: BTreeSet<u32>) -> Result<()> {
        ensure!(
            end > self.last_end,
            CliError::new("out-of-order commit or backward coverage hole")
        );
        self.commit_seq += 1;
        self.last_end = end;
        self.log.spans.push_back(Interval {
            start: self.commit_seq,
            end: self.commit_seq,
            lsn: end,
            pending,
        });
        Ok(())
    }
    pub fn certificate(
        &mut self,
        table: u32,
        cert: &CancellationCertificate,
        defer: bool,
    ) -> Result<()> {
        let first = *cert
            .contributing_commit_seqs
            .first()
            .ok_or_raise(|| CliError::new("empty certificate"))?;
        let last = *cert.contributing_commit_seqs.last().unwrap();
        ensure!(
            cert.min_lsn > self.checkpointed_lsn
                && cert.max_lsn <= self.last_end
                && cert.valid_range()
                && last <= self.commit_seq,
            CliError::new("invalid cancellation range")
        );
        // A contributing obligation is still pending, so it cannot have
        // been coalesced into a completed interval. Bind both endpoints
        // to their canonical transaction ends before accepting the group.
        for &seq in &cert.contributing_commit_seqs {
            let i = self.log.spans.partition_point(|span| span.end < seq);
            ensure!(
                self.log.spans.get(i).is_some_and(|span| span.start == seq
                    && span.end == seq
                    && span.pending.contains(&table)
                    && (seq != first || span.lsn == cert.min_lsn)
                    && (seq != last || span.lsn == cert.max_lsn)),
                CliError::new("cancellation does not match pending commit")
            );
        }
        // All proofs retire in the same global cut. A single high-water
        // mark also pins intervals handed off to a table intent.
        self.replay_barrier = self.replay_barrier.max(cert.max_lsn);
        if !defer {
            return Ok(());
        }
        if let Some((prior, _)) = self.certificates.get_mut(&cert.table_binding_id) {
            return prior.extend(cert).map_err(from_exn);
        }
        let proof = cert.compact().map_err(from_exn)?;
        // Reserve both endpoints even for a single-commit first window.
        let bytes = proof.charge() + (2 - proof.contributing_commit_seqs.len()) * 24;
        ensure!(
            self.certificate_bytes + bytes <= 32 << 20,
            CliError::new("deferred cancellation capacity exceeded")
        );
        let credits = postberg_engine::Credits::reserve(bytes * 3).map_err(from_exn)?;
        self.certificate_bytes += bytes;
        self.certificates
            .insert(proof.table_binding_id.clone(), (proof, credits));
        Ok(())
    }
    pub fn take_deferred(&mut self, binding: &str) -> Option<CancellationCertificate> {
        let (proof, credits) = self.certificates.remove(binding)?;
        self.certificate_bytes -= credits.bytes() / 3;
        Some(proof)
    }
    pub fn complete(&mut self, table: u32, through: u64) {
        for span in &mut self.log.spans {
            if span.lsn <= through {
                span.pending.remove(&table);
            }
        }
    }
    pub fn candidate(&mut self, through: u64) -> Result<u64> {
        self.log.compact(through);
        let mut last = 0;
        let mut prefix = self.candidate_lsn;
        for span in &self.log.spans {
            if !span.pending.is_empty() || span.lsn > through {
                break;
            }
            last = span.end;
            prefix = span.lsn;
        }
        if prefix < self.replay_barrier {
            return Ok(self.candidate_lsn);
        }
        while self.log.spans.front().is_some_and(|s| s.end <= last) {
            let span = self.log.spans.pop_front().unwrap();
            ensure!(
                span.start <= span.end && span.lsn > self.candidate_lsn,
                CliError::new("candidate regression")
            );
            self.candidate_lsn = span.lsn;
        }
        Ok(self.candidate_lsn)
    }
    pub fn installed(&mut self, root: &CheckpointRoot) -> Result<()> {
        ensure!(
            root.writer_epoch == self.epoch
                && root.checkpoint_version > self.version
                && root.checkpointed_lsn >= self.replay_barrier
                && (self.checkpointed_lsn..=self.candidate_lsn).contains(&root.checkpointed_lsn),
            CliError::new("stale checkpoint completion")
        );
        ensure!(
            self.certificates
                .values()
                .all(|(c, _)| c.max_lsn <= root.checkpointed_lsn),
            CliError::new("uncovered cancellation")
        );
        self.certificates.clear();
        self.certificate_bytes = 0;
        self.version = root.checkpoint_version;
        self.checkpointed_lsn = root.checkpointed_lsn;
        self.replay_barrier = 0;
        Ok(())
    }
    pub fn sent(&mut self, lsn: u64) -> Result<()> {
        ensure!(
            self.feedback_lsn <= lsn && lsn == self.checkpointed_lsn && lsn <= self.candidate_lsn,
            CliError::new("unsafe feedback")
        );
        self.feedback_lsn = lsn;
        Ok(())
    }

    /// Return the earliest sealed obligation span that still has pending tables.
    pub fn oldest_pending(&self) -> Option<(u64, BTreeSet<u32>)> {
        self.log
            .spans
            .iter()
            .find(|span| !span.pending.is_empty())
            .map(|span| (span.start, span.pending.clone()))
    }

    /// Build the transitive dependency graph for the oldest blocking obligation,
    /// mapping root `0` -> pending table OIDs + checkpoint CAS (`u64::MAX`).
    pub fn closure_dependencies(
        &self,
        inflight_tables: &BTreeSet<u32>,
    ) -> (Option<u64>, BTreeMap<u64, Vec<u64>>) {
        const CHECKPOINT_WORK_ID: u64 = u64::MAX;
        let mut deps = BTreeMap::new();
        let Some((oldest_seq, pending)) = self.oldest_pending() else {
            if inflight_tables.is_empty() {
                return (None, deps);
            }
            let mut children: Vec<u64> = inflight_tables.iter().map(|&id| u64::from(id)).collect();
            children.push(CHECKPOINT_WORK_ID);
            deps.insert(0, children);
            return (Some(0), deps);
        };
        let root = oldest_seq;
        let mut children: Vec<u64> = pending
            .union(inflight_tables)
            .map(|&id| u64::from(id))
            .collect();
        children.push(CHECKPOINT_WORK_ID);
        deps.insert(root, children);
        (Some(root), deps)
    }
}

#[test]
fn blocked_prefix_compacts_completed_tail() -> Result<()> {
    let mut seq = Sequencer::new(10, None);
    seq.seal(11, [7].into())?;
    for end in 12..=4096 {
        seq.seal(end, [8].into())?;
    }
    seq.complete(8, 4096);
    assert_eq!(seq.candidate(4096)?, 10);
    assert_eq!(seq.log.spans.len(), 2);
    seq.complete(7, 11);
    assert_eq!(seq.candidate(4096)?, 4096);
    assert_eq!(seq.checkpointed_lsn, 10);
    assert!(seq.sent(4096).is_err());
    Ok(())
}
