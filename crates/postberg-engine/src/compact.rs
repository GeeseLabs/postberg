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

use std::collections::BTreeSet;
use std::fs::File;
use std::io::BufReader;
use std::io::BufWriter;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use postberg_iceberg::FileStats;
use postberg_iceberg::Tier;
use runs::Runs;
use runs::pair;
use uuid::Uuid;

use crate::error::failure;
use crate::error::from_exn;
use crate::error::to_index;
use crate::*;

pub(crate) struct Active {
    token: Uuid,
    planning_cursor: Cursor,
    pub installation_cursor: Cursor,
    pub files: BTreeSet<u32>,
    pub delta: BTreeMap<u32, Roaring64Bitmap>,
    pub witness: BTreeMap<checkpoint::Hash, Option<RowLocation>>,
}
pub struct CompactionPlan {
    _state_credits: Credits,
    checkpoint: Option<(Arc<checkpoint::Checkpoint>, checkpoint::Binding)>,
    token: Uuid,
    base: State,
    rel: Relation,
    store: Arc<dyn Store>,
    dir: PathBuf,
    limits: CompactionLimits,
    selection: Selection,
    occupied_l2: Vec<(Vec<u8>, Vec<u8>)>,
    policy: Option<postberg_iceberg::Retention>,
    exclusive_local: bool,
    cancel: Option<Arc<AtomicBool>>,
}
pub struct CompactionReady {
    plan: CompactionPlan,
    lease: Option<String>,
    outputs: Vec<DataFile>,
    stats: Vec<FileStats>,
    remap: RowRemapTable,
    dir: LockedTempDir,
    _output_credits: Credits,
}
pub use postberg_iceberg::CompactionCapacity;
pub(crate) const CAPACITY: CompactionCapacity = CompactionCapacity("compaction capacity exhausted");

/// Returned when a background compaction is cooperatively cancelled during shutdown.
#[derive(Debug)]
pub struct CompactionCancelled;
impl std::fmt::Display for CompactionCancelled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("compaction cancelled")
    }
}
impl std::error::Error for CompactionCancelled {}

/// Returned when a completed compaction rewrite would not strictly reduce
/// table debt (for example, when compressed sparse L1 rows expand across
/// multiple writer flush batches).
#[derive(Debug)]
pub struct NoDebtProgress;
impl std::fmt::Display for NoDebtProgress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("compaction did not reduce debt")
    }
}
impl std::error::Error for NoDebtProgress {}

#[derive(Default)]
struct Batch {
    bytes: usize,
    keys: Vec<EncodedPk>,
    rows: Vec<PgTuple>,
    lineage: Vec<[i64; 2]>,
    sources: Vec<RowLocation>,
}
struct Sink<'a> {
    plan: &'a CompactionPlan,
    lease: Option<&'a str>,
    limit: u64,
    metadata_left: usize,
    remap: Runs,
    moves: BufWriter<File>,
    outputs: Vec<DataFile>,
    stats: Vec<FileStats>,
}
impl Sink<'_> {
    fn flush(&mut self, b: &Batch, r: std::ops::Range<usize>) -> Result<()> {
        if r.is_empty() {
            return Ok(());
        }
        let keys = &b.keys[r.clone()];
        let variant_fields = variant_field_ids(&self.plan.base.schema);
        let bytes = encode_data(
            &self.plan.rel,
            &b.rows[r.clone()],
            keys,
            (self.plan.base.version == 3).then_some(&b.lineage[r.clone()]),
            &variant_fields,
        )?;
        if bytes.len() as u64 > self.limit {
            if r.len() <= 1 {
                return Err(failure(CAPACITY));
            }
            drop(bytes);
            let mid = r.start + r.len() / 2;
            self.flush(b, r.start..mid)?;
            return self.flush(b, mid..r.end);
        }
        self.metadata_left = self
            .metadata_left
            .checked_sub(
                self.plan.store.root().len() + keys[0].0.len() + keys.last().unwrap().0.len() + 768,
            )
            .ok_or_else(|| failure(CAPACITY))?;
        let token = u32::try_from(self.outputs.len()).map_err(failure)?;
        let file = put_data(&*self.plan.store, r.len(), bytes, self.lease)?;
        for (pos, (old, pk)) in b.sources[r].iter().zip(keys).enumerate() {
            let dst = pair(token, pos.try_into().map_err(failure)?);
            self.remap
                .push(pair(old.file_id, old.row_pos).to_vec(), dst.to_vec())?;
            runs::write(&mut self.moves, &pk.0, &[&old.encode()[..], &dst].concat())?;
        }
        self.stats.push(FileStats {
            tier: self.plan.selection.tier,
            min_pk: keys[0].0.clone(),
            max_pk: keys.last().unwrap().0.clone(),
            ..Default::default()
        });
        self.outputs.push(file);
        Ok(())
    }
}
impl CompactionPlan {
    pub fn selection(&self) -> &Selection {
        &self.selection
    }
    pub fn with_cancel(mut self, cancel: Arc<AtomicBool>) -> Self {
        self.cancel = Some(cancel);
        self
    }
    fn check_cancelled(&self) -> Result<()> {
        if self
            .cancel
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            return Err(failure(CompactionCancelled));
        }
        Ok(())
    }
    pub fn execute(self) -> Result<CompactionReady> {
        let lease = self
            .checkpoint
            .as_ref()
            .map(|(cp, b)| {
                cp.staging(
                    b,
                    self.store.root().into(),
                    (self.base.id != 0).then_some(self.base.id),
                    self.policy,
                    self.exclusive_local,
                )
            })
            .transpose()?;
        let result = self.rewrite(lease.as_deref());
        if result.is_err()
            && let (Some((cp, _)), Some(id)) = (&self.checkpoint, &lease)
        {
            cp.abandon(id.clone())?;
        }
        let rewritten = result?;
        Ok(CompactionReady {
            plan: self,
            lease,
            outputs: rewritten.outputs,
            stats: rewritten.stats,
            remap: rewritten.remap,
            dir: rewritten.dir,
            _output_credits: rewritten.output_credits,
        })
    }
    fn rewrite(&self, lease: Option<&str>) -> Result<RewrittenOutput> {
        let memory = if self.selection.class == Class::O {
            self.limits.memory.min(8 << 20)
        } else {
            self.limits.memory
        };
        self.check_cancelled()?;
        let mut credits = Credits::worker(memory)?;
        let dir = LockedTempDir::new_in(&self.dir)?;
        let mut live = BufWriter::new(File::create(dir.path().join("live")).map_err(failure)?);
        let mut rows = Runs::new(dir.path(), memory);
        if !self.selection.promote {
            let mut last = None;
            scan_budgeted(
                &*self.store,
                &self.base,
                &self.rel,
                Some(dir.path()),
                Some(memory),
                |pk, row, loc, ancestry| {
                    self.check_cancelled()?;
                    ensure!(
                        self.base.version != 3 || ancestry.iter().all(|v| *v >= 0),
                        EngineError::new("unassigned row lineage")
                    );
                    if row_bytes(&row) + pk.0.len() + 128 > memory / 8 {
                        return Err(failure(CAPACITY));
                    }
                    if last != Some(loc.file_id) {
                        rows.flush()?;
                        last = Some(loc.file_id);
                    }
                    live.write_all(&pair(loc.file_id, loc.row_pos))
                        .map_err(failure)?;
                    // Fixed-width lineage plus the spill codec whose maximum
                    // encoded size is one typed slot per field plus its bytes.
                    let mut payload = Vec::with_capacity(36 + row_bytes(&row));
                    payload.extend(loc.encode());
                    for n in ancestry {
                        payload.extend(n.to_le_bytes());
                    }
                    write_tuple(&row, |part| payload.write_all(part))?;
                    rows.push(pk.0, payload)
                },
            )?;
        }
        live.flush().map_err(failure)?;
        let mut sink = Sink {
            plan: self,
            lease,
            limit: if self.selection.class == Class::A {
                self.limits.target / 2
            } else {
                self.limits.target
            },
            moves: BufWriter::new(File::create(dir.path().join("moves")).map_err(failure)?),
            metadata_left: memory / 4,
            remap: Runs::new(dir.path(), memory),
            outputs: vec![],
            stats: vec![],
        };
        let mut batch = Batch::default();
        let mut prior = None;
        rows.merge(
            self.selection
                .composite
                .then_some(self.limits.target as usize),
            |(k, v)| {
                self.check_cancelled()?;
                ensure!(
                    prior.as_ref().is_none_or(|p| p < &k),
                    EngineError::new("duplicate or unordered live PK")
                );
                prior = Some(k.clone());
                let loc = RowLocation::decode(
                    v.get(..16)
                        .ok_or_raise(|| EngineError::new("invalid source"))?,
                )
                .map_err(from_exn)?;
                let mut input = v
                    .get(32..)
                    .ok_or_raise(|| EngineError::new("short compaction record"))?;
                let lineage = [
                    i64::from_le_bytes(v[16..24].try_into().map_err(failure)?),
                    i64::from_le_bytes(v[24..32].try_into().map_err(failure)?),
                ];
                let mut room = memory / 8;
                let row = read_tuple(&mut input, |bytes| {
                    room = room.checked_sub(bytes).ok_or_else(|| failure(CAPACITY))?;
                    Ok(())
                })?;
                ensure!(
                    input.is_empty(),
                    EngineError::new("trailing compaction bytes")
                );
                drop(v);
                ensure!(
                    key(&self.rel, &row)?.0 == k,
                    EngineError::new("corrupt scratch key")
                );
                let n = row_bytes(&row) + k.len() + 128;
                let bridges_l2_gap = !self.occupied_l2.is_empty()
                    && batch.keys.last().is_some_and(|prev| {
                        let idx = self
                            .occupied_l2
                            .partition_point(|(_, hi)| hi.as_slice() <= prev.0.as_slice());
                        self.occupied_l2.get(idx).is_some_and(|(lo, _)| {
                            prev.0.as_slice() < lo.as_slice() && lo.as_slice() <= k.as_slice()
                        })
                    });
                if (batch.bytes + n > memory / 16 || bridges_l2_gap) && !batch.rows.is_empty() {
                    sink.flush(&batch, 0..batch.rows.len())?;
                    batch = Batch::default();
                }
                // Leave room for Arrow, page encoding, compression, PUT,
                // and both merge heaps. A singleton may exceed the batch goal.
                if n > memory / 12 {
                    return Err(failure(CAPACITY));
                }
                batch.bytes += n;
                batch.keys.push(EncodedPk(k));
                batch.rows.push(row);
                batch.sources.push(loc);
                batch.lineage.push(lineage);
                Ok(())
            },
        )?;
        sink.flush(&batch, 0..batch.rows.len())?;
        drop(batch);
        sink.moves.flush().map_err(failure)?;
        let used_metadata = (memory / 4).saturating_sub(sink.metadata_left);
        let output_credits = credits.split(used_metadata)?;
        let remap =
            RowRemapTable::build(dir.path(), cursor(&self.base), sink.remap, &sink.outputs)?;
        Ok(RewrittenOutput {
            outputs: sink.outputs,
            stats: sink.stats,
            remap,
            dir,
            output_credits,
        })
    }
}

struct RewrittenOutput {
    outputs: Vec<DataFile>,
    stats: Vec<FileStats>,
    remap: RowRemapTable,
    dir: LockedTempDir,
    output_credits: Credits,
}

/// Merge the ordered location journal with the current index twice.
/// The first pass audits before POST, the second installs an invisible
/// generation under the cursor CAS. No table-sized vector of index ops.
pub(crate) struct Moves {
    dir: LockedTempDir,
    active: Active,
    ids: Vec<u32>,
}
impl Moves {
    pub fn stream(
        &self,
        index: &dyn PkIndex,
        table: u32,
        emit: &mut dyn FnMut(EncodedPk, RowLocation) -> Result<()>,
    ) -> Result<()> {
        let mut reader =
            BufReader::new(File::open(self.dir.path().join("moves")).map_err(failure)?);
        let mut pending = runs::record(&mut reader)?;
        let delta = |loc: RowLocation| {
            self.active
                .delta
                .get(&loc.file_id)
                .is_some_and(|m| m.contains(loc.row_pos as u64))
        };
        let decode = |v: &[u8]| -> Result<RowLocation> {
            RowLocation::decode(
                v.get(..16)
                    .ok_or_raise(|| EngineError::new("invalid move"))?,
            )
            .map_err(from_exn)
        };
        index
            .visit(table, &mut |key, loc| {
                while let Some((k, v)) = &pending
                    && k < &key.0
                {
                    ensure!(
                        delta(decode(v).map_err(to_index)?)
                            && self.active.witness.get(&checkpoint::digest(k)) == Some(&None),
                        postberg_index::IndexError::new("unexplained compaction index mismatch")
                    );
                    pending = runs::record(&mut reader).map_err(to_index)?;
                }
                if let Some((k, v)) = &pending
                    && k == &key.0
                {
                    let old = decode(v).map_err(to_index)?;
                    let (token, row_pos) = runs::split(&v[16..]).map_err(to_index)?;
                    pending = runs::record(&mut reader).map_err(to_index)?;
                    if !delta(old) {
                        ensure!(
                            loc == old && loc.commit_lsn <= self.active.planning_cursor.lsn,
                            postberg_index::IndexError::new(
                                "unexplained compaction index mismatch"
                            )
                        );
                        return emit(
                            key,
                            RowLocation {
                                file_id: self.ids[token as usize],
                                row_pos,
                                commit_lsn: self.active.planning_cursor.lsn,
                            },
                        )
                        .map_err(to_index);
                    }
                    ensure!(
                        self.active.witness.get(&checkpoint::digest(&key.0)) == Some(&Some(loc))
                            && loc.commit_lsn > self.active.planning_cursor.lsn
                            && loc.commit_lsn <= self.active.installation_cursor.lsn,
                        postberg_index::IndexError::new("unexplained delta location")
                    );
                }
                ensure!(
                    !self.active.files.contains(&loc.file_id),
                    postberg_index::IndexError::new("unexplained compaction index mismatch")
                );
                emit(key, loc).map_err(to_index)
            })
            .map_err(from_exn)?;
        while let Some((k, v)) = pending {
            ensure!(
                delta(decode(&v)?)
                    && self.active.witness.get(&checkpoint::digest(&k)) == Some(&None),
                EngineError::new("unexplained compaction index mismatch")
            );
            pending = runs::record(&mut reader)?;
        }
        Ok(())
    }
}
impl Coordinator {
    pub fn configure_compaction(&mut self, limits: CompactionLimits) -> Result<()> {
        limits.validate()?;
        ensure!(self.active.is_none(), EngineError::new("active compaction"));
        self.limits = limits;
        Ok(())
    }
    pub fn can_compact(&self) -> bool {
        !self.failed
            && !self.dirty
            && self.publication.frozen.is_empty()
            && !self.truncate
            && self.active.is_none()
    }
    pub fn compactions(&self) -> Vec<Selection> {
        candidates(&self.state, self.limits)
    }
    pub fn fits_compaction(&self) -> bool {
        self.publication.frozen.is_empty()
            && (!self.compactions().is_empty()
                || self.state.files.len() >= 2
                || self.state.files.values().any(|f| f.delete.is_some()))
    }
    pub fn plan(&mut self) -> Result<CompactionPlan> {
        self.plan_class(None)
    }
    pub fn plan_class(&mut self, class: Option<Class>) -> Result<CompactionPlan> {
        ensure!(
            self.can_compact(),
            EngineError::new("cannot start compaction")
        );
        self.catalog.acquire(self.state.id).map_err(from_exn)?;
        // Freeze inherited v2 ranges in a metadata-only v3 snapshot before
        // any row is reordered. Allocation retries can still change these
        // ranges until that snapshot commits.
        if self.state.version == 3 && self.state.files.values().any(|f| f.first_row.is_none()) {
            let mut upgrade = self.state.successor();
            let proposal = if let Some((cp, b)) = &self.publication.checkpoint {
                let lease = cp.staging(
                    b,
                    self.catalog.store().root().into(),
                    Some(self.state.id),
                    self.catalog.retention(),
                    self.catalog.is_exclusive_local(),
                )?;
                upgrade.staging_id = Some(lease.clone());
                Some(checkpoint::Proposal {
                    key: self.binding_id(),
                    lease,
                    parent: self.state.id,
                    predecessor: self.published_batch_id(),
                    successor: self.published_batch_id() + 1,
                    commits: vec![],
                    cancellations: vec![],
                })
            } else {
                None
            };
            self.publish(
                upgrade,
                vec![],
                BTreeMap::new(),
                PublicationKind::Replace(None),
                Crash::None,
                proposal,
            )?;
        }
        let candidate = self
            .compactions()
            .into_iter()
            .find(|job| class.is_none_or(|c| c == job.class));
        ensure!(
            class.is_none() || candidate.is_some(),
            EngineError::new("class no longer eligible")
        );

        // Explicit maintenance of an under-threshold table remains available.
        let selection = candidate.unwrap_or_else(|| Selection {
            class: Class::A,
            inputs: self.state.files.keys().copied().collect(),
            tier: if self.state.stats.values().any(|st| st.tier == Tier::L2) {
                Tier::L2
            } else {
                Tier::L1
            },
            promote: false,
            composite: false,
        });
        let state_credits = self.state_credits()?;
        // For L2 Class B rewrites across disjoint PK ranges, record merged
        // surviving L2 intervals before filtering `base` down to inputs so
        // writer flush boundaries preserve gaps across intervening L2 files.
        let mut occupied_l2: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        if selection.tier == Tier::L2 && selection.class == Class::B {
            let mut spans: Vec<(&[u8], &[u8])> = self
                .state
                .files
                .keys()
                .filter(|id| !selection.inputs.contains(id))
                .filter_map(|id| self.state.stats.get(id))
                .filter(|st| st.tier == Tier::L2 && !st.min_pk.is_empty() && !st.max_pk.is_empty())
                .map(|st| (st.min_pk.as_slice(), st.max_pk.as_slice()))
                .collect();
            spans.sort_unstable();
            for (lo, hi) in spans {
                if let Some((_, last_hi)) = occupied_l2.last_mut()
                    && lo <= last_hi.as_slice()
                {
                    if hi > last_hi.as_slice() {
                        *last_hi = hi.to_vec();
                    }
                } else {
                    occupied_l2.push((lo.to_vec(), hi.to_vec()));
                }
            }
        }
        let token = Uuid::new_v4();
        let mut base = self.state.clone();
        base.files.retain(|id, _| selection.inputs.contains(id));
        base.stats.retain(|id, _| selection.inputs.contains(id));
        let planning_cursor = cursor(&self.state);
        self.active = Some(Active {
            token,
            planning_cursor,
            installation_cursor: planning_cursor,
            files: selection.inputs.clone(),
            delta: BTreeMap::new(),
            witness: BTreeMap::new(),
        });
        Ok(CompactionPlan {
            _state_credits: state_credits,
            checkpoint: self.publication.checkpoint.clone(),
            token,
            base,
            rel: self.relation.clone(),
            store: self.catalog.store(),
            dir: self
                .buffer
                .spool
                .as_ref()
                .map_or_else(std::env::temp_dir, |(pool, _)| pool.dir.clone()),
            limits: self.limits,
            selection,
            occupied_l2,
            policy: self.catalog.retention(),
            exclusive_local: self.catalog.is_exclusive_local(),
            cancel: None,
        })
    }
    pub fn cancel_compaction(&mut self) {
        self.active = None;
    }
    pub fn discard_compaction(&mut self, ready: CompactionReady) -> Result<()> {
        if self
            .active
            .as_ref()
            .is_some_and(|a| a.token == ready.plan.token)
        {
            self.cancel_compaction();
        }
        if let Some(id) = ready.lease {
            self.checkpoint()
                .ok_or_raise(|| EngineError::new("missing checkpoint"))?
                .abandon(id)?;
        }
        Ok(())
    }
    pub fn can_finish(&self, ready: &CompactionReady) -> bool {
        self.active.as_ref().is_some_and(|a| {
            a.token == ready.plan.token
                && a.planning_cursor == ready.remap.source_gen
                && a.installation_cursor == cursor(&self.state)
                && self.state.epoch == ready.plan.base.epoch
        })
    }
    pub fn finish(&mut self, mut ready: CompactionReady, crash: Crash) -> Result<()> {
        ensure!(
            !self.failed && !self.dirty && self.publication.frozen.is_empty() && !self.truncate,
            EngineError::new("coordinator unavailable")
        );
        let was_current = self.can_finish(&ready);
        self.refresh_external()?;
        if was_current && self.active.is_none() {
            return self.discard_compaction(ready);
        }
        if !self.can_finish(&ready) {
            self.discard_compaction(ready)?;
            bail!(EngineError::new("stale plan"));
        }
        let active = self
            .active
            .take()
            .ok_or_raise(|| EngineError::new("no compaction"))?;
        ensure!(
            self.index.cursor(self.relation.id).map_err(from_exn)? == active.installation_cursor,
            EngineError::new("installation cursor changed")
        );
        let mut next = self.state.successor();
        next.staging_id = ready.lease.clone();
        let selection = &ready.plan.selection;
        let mut prior = DeleteCache::default();
        let mut current = DeleteCache::default();
        for (&id, old) in &ready.plan.base.files {
            let f = next
                .files
                .get(&id)
                .ok_or_raise(|| EngineError::new("retired input"))?;
            ensure!(
                old.path == f.path
                    && old.sequence == f.sequence
                    && old.file_sequence_number == f.file_sequence_number
                    && old.count == f.count
                    && old.size == f.size
                    && old.first_row == f.first_row,
                EngineError::new("input changed")
            );
            let fingerprint = |s: &State| s.stats.get(&id).map_or([0; 32], |v| v.fingerprint);
            if active.delta.contains_key(&id)
                || fingerprint(&self.state) != fingerprint(&ready.plan.base)
            {
                let mut expected = prior.mask(&*ready.plan.store, &ready.plan.base, old)?;
                if let Some(d) = active.delta.get(&id) {
                    ensure!(expected.is_disjoint(d), EngineError::new("duplicate delta"));
                    expected |= d;
                }
                ensure!(
                    expected == current.mask(&*ready.plan.store, &self.state, f)?,
                    EngineError::new("unexplained delete fingerprint")
                );
            }
            if selection.promote {
                next.stats.entry(id).or_default().tier = Tier::L1;
            } else {
                next.additional_positions.remove(&f.path);
                next.files.remove(&id);
                next.stats.remove(&id);
            }
        }
        let mut ids = vec![];
        for (file, stats) in ready.outputs.into_iter().zip(ready.stats) {
            let id = attach(&mut next, file, active.planning_cursor.lsn)?;
            next.stats.insert(id, stats);
            ids.push(id);
        }
        let mut changes = BTreeMap::<u32, Roaring64Bitmap>::new();
        let moves = if selection.promote {
            None
        } else {
            for (&source, dv) in &active.delta {
                for pos in dv {
                    let (token, p) = ready
                        .remap
                        .lookup(source, pos.try_into().map_err(failure)?)?
                        .ok_or_raise(|| EngineError::new("missing remap"))?;
                    ensure!(
                        changes
                            .entry(ids[token as usize])
                            .or_default()
                            .insert(p as u64),
                        EngineError::new("duplicate remap")
                    );
                }
            }
            for id in &ids {
                if let Some(mask) = changes.get(id) {
                    next.stats.get_mut(id).unwrap().set_mask(mask, 1);
                }
            }
            let moves = Moves {
                dir: ready.dir,
                active,
                ids,
            };
            if let Err(e) = moves.stream(&*self.index, self.relation.id, &mut |_, _| Ok(())) {
                self.failed = true;
                return Err(e);
            }
            Some(Box::new(moves))
        };
        {
            let before = debt(&self.state, self.limits);
            let after = debt(&next, self.limits);
            // The RFC's DV-count trigger is independent of the five
            // components: sparse DV consolidation can tie on the tuple.
            let descriptors = |s: &State| {
                s.files
                    .values()
                    .filter_map(|f| f.delete.as_ref())
                    .chain(s.additional_positions.values().flatten())
                    .map(|d| (&d.path, d.offset))
                    .collect::<BTreeSet<_>>()
                    .len()
            };
            // write_deletes emits one shared position object in v2 or one
            // new Puffin blob per remapped target in v3.
            let added = if next.version == 2 {
                usize::from(!changes.is_empty())
            } else {
                changes.len()
            };
            let sparse = selection.class == Class::B
                && descriptors(&next) + added < descriptors(&self.state)
                && after == before
                && selection
                    .inputs
                    .iter()
                    .any(|id| self.state.stats[id].dv_count >= 64);
            if !(after < before || sparse) {
                if let (Some(cp), Some(id)) = (self.checkpoint(), ready.lease) {
                    cp.abandon(id)?;
                }
                if ready.plan.base.id != self.state.id {
                    // A CDC delta can turn a clean output into a dirty one.
                    // Discard the private rewrite and let the scheduler replan.
                    return Ok(());
                }
                return Err(failure(NoDebtProgress));
            }
        }
        let proposal = ready.lease.map(|lease| checkpoint::Proposal {
            key: self.binding_id(),
            lease,
            parent: self.state.id,
            predecessor: self.published_batch_id(),
            successor: self.published_batch_id() + 1,
            commits: vec![],
            cancellations: vec![],
        });
        self.publish(
            next,
            vec![],
            changes,
            PublicationKind::Replace(moves),
            crash,
            proposal,
        )
    }
}
