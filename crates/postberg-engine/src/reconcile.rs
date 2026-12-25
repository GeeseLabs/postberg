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

//! Trusted external replacements are checked against a protected logical
//! anchor. Neither snapshot sequence arithmetic nor summary LSNs prove ancestry.
use std::collections::BTreeSet;
use std::fs::File;
use std::io::BufReader;
use std::io::BufWriter;
use std::io::Write;
use std::path::Path;

use checkpoint::Binding;
use checkpoint::Checkpoint;
use checkpoint::TableCheckpoint;
use exn::ResultExt;
use serde_json::Value;

use crate::error::failure;
use crate::error::from_exn;
use crate::error::to_index;
use crate::*;

pub(crate) fn snapshot(meta: &Value, id: u64) -> Result<&Value> {
    let mut matches = meta["snapshots"]
        .as_array()
        .ok_or_raise(|| EngineError::new("missing history"))?
        .iter()
        .filter(|s| s["snapshot-id"] == id);
    let snap = matches
        .next()
        .ok_or_raise(|| EngineError::new("missing ancestor, resnapshot required"))?;
    ensure!(
        matches.next().is_none(),
        EngineError::new("ambiguous snapshot")
    );
    Ok(snap)
}
fn chain(meta: &Value, b: &Binding, anchor: u64) -> Result<Vec<u64>> {
    ensure!(
        b.target_ref == "main" && meta["table-uuid"] == b.table_uuid,
        EngineError::new("wrong destination or target_ref")
    );
    let mut head = postberg_iceberg::head(meta)
        .map_err(from_exn)?
        .ok_or_raise(|| EngineError::new("lost destination"))?;
    let mut seen = BTreeSet::new();
    let mut ids = vec![];
    let mut upper = u64::MAX;
    loop {
        ensure!(seen.insert(head), EngineError::new("cyclic history"));
        let snap = snapshot(meta, head)?;
        let sequence = snap["sequence-number"]
            .as_u64()
            .ok_or_raise(|| EngineError::new("missing sequence"))?;
        ensure!(
            sequence < upper,
            EngineError::new("divergent snapshot sequence")
        );
        upper = sequence;
        if head == anchor {
            break;
        }
        ids.push(head);
        head = snap["parent-snapshot-id"].as_u64().ok_or_raise(|| {
            EngineError::new("rollback or missing ancestor, resnapshot required")
        })?;
    }
    ids.reverse();
    Ok(ids)
}

const RECONCILE_SCAN_MEMORY: usize = 64 << 20;

fn scope(
    old: &State,
    new: &State,
    old_masks: &BTreeMap<String, checkpoint::Hash>,
    new_masks: &BTreeMap<String, checkpoint::Hash>,
) -> Result<BTreeSet<String>> {
    let paths = new
        .files
        .values()
        .map(|f| (&f.path, f))
        .collect::<BTreeMap<_, _>>();
    let mut affected = BTreeSet::new();
    for f in old.files.values() {
        if let Some(other) = paths.get(&f.path) {
            ensure!(
                (
                    f.count,
                    f.size,
                    f.sequence,
                    f.file_sequence_number,
                    f.first_row
                ) == (
                    other.count,
                    other.size,
                    other.sequence,
                    other.file_sequence_number,
                    other.first_row
                ) && old.partitions.get(&f.path) == new.partitions.get(&f.path),
                EngineError::new("surviving descriptor changed")
            );
            if old_masks.get(&f.path) == new_masks.get(&f.path) {
                continue;
            }
        }
        affected.insert(f.path.clone());
    }
    Ok(affected)
}
// Include unaffected keys in the same ordered stream. Their scope bit
// prevents cross-scope substitution and the uniqueness check covers both.
fn physical(
    store: &dyn Store,
    s: &State,
    rel: &Relation,
    affected: &BTreeSet<String>,
    dir: &Path,
) -> Result<File> {
    let mut runs = runs::Runs::new(dir, 16 << 20);
    scan_budgeted(
        store,
        s,
        rel,
        Some(dir),
        Some(RECONCILE_SCAN_MEMORY),
        |pk, row, loc, lineage| {
            let mut value = vec![affected.contains(&s.files[&loc.file_id].path) as u8];
            value.extend(checkpoint::digest(
                &serde_json::to_vec(&(row, (s.version == 3).then_some(lineage)))
                    .map_err(failure)?,
            ));
            value.extend(loc.encode());
            runs.push(pk.0, value)
        },
    )?;
    let file = tempfile::tempfile_in(dir).map_err(failure)?;
    let mut out = BufWriter::new(file);
    let mut last = None;
    runs.merge(None, |(k, v)| {
        ensure!(
            last.as_ref() != Some(&k),
            EngineError::new("duplicate live key or unaffected collision")
        );
        runs::write(&mut out, &k, &v)?;
        last = Some(k);
        Ok(())
    })?;
    out.flush().map_err(failure)?;
    let mut file = out.into_inner().map_err(failure)?;
    std::io::Seek::rewind(&mut file).map_err(failure)?;
    Ok(file)
}
fn equivalent(
    store: &dyn Store,
    old: &State,
    new: &State,
    rel: &Relation,
    dir: &Path,
) -> Result<()> {
    ensure!(
        old.schema == new.schema && old.version == new.version,
        EngineError::new("unproven schema change")
    );
    let old_masks = effective_mask_digests(store, old, dir, RECONCILE_SCAN_MEMORY)?;
    let new_masks = effective_mask_digests(store, new, dir, RECONCILE_SCAN_MEMORY)?;
    let mut left = BufReader::new(physical(
        store,
        old,
        rel,
        &scope(old, new, &old_masks, &new_masks)?,
        dir,
    )?);
    let mut right = BufReader::new(physical(
        store,
        new,
        rel,
        &scope(new, old, &new_masks, &old_masks)?,
        dir,
    )?);
    loop {
        match (runs::record(&mut left)?, runs::record(&mut right)?) {
            (None, None) => return Ok(()),
            (Some((a, v)), Some((b, w))) if a == b && v[..33] == w[..33] => (),
            _ => bail!(EngineError::new(
                "external rewrite lost or introduced live rows, masks or lineage"
            )),
        }
    }
}
fn parity(index: &dyn PkIndex, table: u32, file: File) -> Result<()> {
    let mut input = BufReader::new(file);
    index
        .visit(table, &mut |key, loc| {
            let (k, v) = runs::record(&mut input)
                .map_err(to_index)?
                .ok_or_raise(|| postberg_index::IndexError::new("extra index key"))?;
            ensure!(
                key.0 == k && loc == RowLocation::decode(&v[33..])?,
                postberg_index::IndexError::new("index parity mismatch")
            );
            Ok(())
        })
        .map_err(from_exn)?;
    ensure!(
        runs::record(&mut input)?.is_none(),
        EngineError::new("missing index key")
    );
    Ok(())
}
const DICT_WIRE_LIMIT: usize = 64 << 20;
const REKEY_SLAB: usize = 64 << 10;

struct RekeyBudget {
    donor_limit: Option<usize>,
    reserved: Vec<Credits>,
    reserved_bytes: usize,
    raw_pk_bytes: usize,
    files: usize,
}

impl RekeyBudget {
    fn new(donor_limit: Option<usize>) -> Self {
        Self {
            donor_limit,
            reserved: vec![],
            reserved_bytes: 0,
            raw_pk_bytes: 0,
            files: 0,
        }
    }

    fn charge(&mut self, added_files: usize, added_raw_bytes: usize) -> Result<()> {
        let files = self
            .files
            .checked_add(added_files)
            .ok_or_raise(|| EngineError::new("reconciled file count overflow"))?;
        let raw = self
            .raw_pk_bytes
            .checked_add(added_raw_bytes)
            .ok_or_raise(|| EngineError::new("reconciled primary-key size overflow"))?;
        let dict_wire = raw
            .checked_mul(2)
            .and_then(|n| n.checked_add(files.checked_mul(128)?))
            .ok_or_raise(|| EngineError::new("reconciled dictionary size overflow"))?;
        ensure!(
            dict_wire <= DICT_WIRE_LIMIT,
            EngineError::new("reconciled primary-key ranges exceed dictionary limit")
        );
        // Account for bounds map + State.stats + transient view clone +
        // hex-encoded dictionary serialization buffer.
        let mem = raw
            .checked_mul(4)
            .and_then(|n| n.checked_add(files.checked_mul(256)?))
            .ok_or_raise(|| EngineError::new("reconciled primary-key memory overflow"))?;
        if let Some(limit) = self.donor_limit {
            ensure!(
                mem <= limit,
                EngineError::new("reconciled primary-key ranges exceed memory budget")
            );
        } else {
            while self.reserved_bytes < mem {
                let chunk = (mem - self.reserved_bytes).max(REKEY_SLAB);
                let slab = Credits::reserve(chunk).or_raise(|| {
                    EngineError::new("reconciled primary-key ranges exceed memory budget")
                })?;
                self.reserved_bytes = self.reserved_bytes.saturating_add(chunk);
                self.reserved.push(slab);
            }
        }
        self.files = files;
        self.raw_pk_bytes = raw;
        Ok(())
    }
}

fn rekey(
    store: &dyn Store,
    old: &State,
    mut new: State,
    rel: &Relation,
    dir: &Path,
    donor_limit: Option<usize>,
) -> Result<State> {
    let prior = old
        .files
        .iter()
        .map(|(&id, f)| (&f.path, (id, f)))
        .collect::<BTreeMap<_, _>>();
    new.next_file = old.next_file;
    new.relation = old.relation.clone();
    new.slot = old.slot.clone();
    new.epoch = old.epoch;
    new.reset_generation = old.reset_generation;
    new.lsn = old.lsn;
    let mut stats = std::mem::take(&mut new.stats);
    for (raw, mut f) in std::mem::take(&mut new.files) {
        ensure!(
            postberg_iceberg::owned_path(store.root(), &f.path) && f.count <= u32::MAX as u64,
            EngineError::new("foreign path or row capacity")
        );
        let mut st = stats.remove(&raw).unwrap_or_default();
        let id = if let Some(&(id, prior)) = prior.get(&f.path) {
            f.lsn = prior.lsn;
            if let Some(prev) = old.stats.get(&id) {
                st.tier = prev.tier;
                st.min_pk = prev.min_pk.clone();
                st.max_pk = prev.max_pk.clone();
            }
            id
        } else {
            new.next_file = new
                .next_file
                .checked_add(1)
                .ok_or_raise(|| EngineError::new("file id overflow"))?;
            f.lsn = old.lsn;
            st.tier = postberg_iceberg::Tier::L2;
            new.next_file
        };
        new.files.insert(id, f);
        new.stats.insert(id, st);
    }
    let mut bounds = BTreeMap::<u32, (Vec<u8>, Vec<u8>)>::new();
    let mut budget = RekeyBudget::new(donor_limit);
    scan_budgeted(
        store,
        &new,
        rel,
        Some(dir),
        Some(RECONCILE_SCAN_MEMORY),
        |pk, _, loc, _| {
            match bounds.entry(loc.file_id) {
                std::collections::btree_map::Entry::Vacant(slot) => {
                    budget.charge(1, pk.0.len().saturating_mul(2))?;
                    slot.insert((pk.0.clone(), pk.0));
                }
                std::collections::btree_map::Entry::Occupied(mut slot) => {
                    let (min, max) = slot.get_mut();
                    if pk.0 < *min {
                        if pk.0.len() > min.len() {
                            budget.charge(0, pk.0.len() - min.len())?;
                        }
                        *min = pk.0;
                    } else if pk.0 > *max {
                        if pk.0.len() > max.len() {
                            budget.charge(0, pk.0.len() - max.len())?;
                        }
                        *max = pk.0;
                    }
                }
            }
            Ok(())
        },
    )?;
    for (id, (min, max)) in bounds {
        let st = new.stats.get_mut(&id).unwrap();
        st.min_pk = min;
        st.max_pk = max;
    }
    Ok(new)
}
impl Checkpoint {
    /// Validate a retained chain, cutting a segment at every proven own
    /// operation. An own overwrite changes the expected logical state.
    pub fn verify_chain(
        &self,
        cat: &dyn IcebergCatalog,
        t: &TableCheckpoint,
        dir: &Path,
    ) -> Result<State> {
        let meta = cat.metadata().map_err(from_exn)?;
        self.verify_segments(&*cat.store(), &meta, t, dir, None, None, None)
    }
    pub fn verify_chain_with_budget(
        &self,
        cat: &dyn IcebergCatalog,
        t: &TableCheckpoint,
        dir: &Path,
        range_budget: usize,
    ) -> Result<State> {
        let meta = cat.metadata().map_err(from_exn)?;
        self.verify_segments(&*cat.store(), &meta, t, dir, None, None, Some(range_budget))
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "segment verification threads explicit store, metadata, directory, and budget parameters"
    )]
    fn verify_segments(
        &self,
        store: &dyn Store,
        meta: &Value,
        t: &TableCheckpoint,
        dir: &Path,
        known_anchor: Option<&State>,
        prepaid_dict: Option<usize>,
        donor_limit: Option<usize>,
    ) -> Result<State> {
        postberg_iceberg::validate_descriptor(meta).map_err(from_exn)?;
        ensure!(
            self.trusted(),
            EngineError::new("external writers disabled")
        );
        let ids = chain(meta, &t.binding, t.last_snapshot_id)?;
        let mut old = if let Some(anchor) = known_anchor {
            anchor.clone()
        } else {
            self.load_anchor_prepaid(store, meta, t, prepaid_dict)?
        };
        let mut rel: Relation = serde_json::from_value(old.relation.clone()).map_err(failure)?;
        let mut end = None;
        for id in ids.into_iter().map(Some).chain([None]) {
            let own = if let Some(id) = id {
                let snap = snapshot(meta, id)?;
                let own = self.durable_own(&t.binding, snap)?;
                if own.is_none() {
                    ensure!(
                        snap["summary"]["operation"] == "replace",
                        EngineError::new("unauthorized external operation")
                    );
                    end = Some(id);
                    continue;
                }
                own
            } else {
                None
            };
            if let Some(last) = end.take() {
                let new = postberg_iceberg::read_snapshot(store, meta, snapshot(meta, last)?)
                    .map_err(from_exn)?;
                equivalent(store, &old, &new, &rel, dir)?;
                old = rekey(store, &old, new, &rel, dir, donor_limit)?;
            }
            if let Some(p) = own {
                ensure!(
                    p.expected_parent_snapshot_id == Some(old.id as i64),
                    EngineError::new("unexpected own predecessor")
                );
                old = self.load_anchor_prepaid(store, meta, &p.successor, prepaid_dict)?;
                rel = serde_json::from_value(old.relation.clone()).map_err(failure)?;
            }
        }
        Ok(old)
    }
    pub(crate) fn reconcile_dict_budget(
        &self,
        meta: &Value,
        t: &TableCheckpoint,
        has_anchor: bool,
    ) -> Result<usize> {
        let mut peak = if has_anchor {
            0
        } else {
            Checkpoint::dict_load_bytes(t)
        };
        for id in chain(meta, &t.binding, t.last_snapshot_id)? {
            let snap = snapshot(meta, id)?;
            if let Some(p) = self.durable_own(&t.binding, snap)? {
                peak = peak.max(Checkpoint::dict_load_bytes(&p.successor));
            }
        }
        Ok(peak)
    }
    pub(crate) fn load_anchor(
        &self,
        store: &dyn Store,
        meta: &Value,
        t: &TableCheckpoint,
    ) -> Result<State> {
        self.load_anchor_prepaid(store, meta, t, None)
    }
    fn load_anchor_prepaid(
        &self,
        store: &dyn Store,
        meta: &Value,
        t: &TableCheckpoint,
        prepaid_dict: Option<usize>,
    ) -> Result<State> {
        let snap = snapshot(meta, t.last_snapshot_id)?;
        let mut state = postberg_iceberg::read_snapshot(store, meta, snap).map_err(from_exn)?;
        if let Some((relation, slot)) = self.anchor_context(t, snap)? {
            state.relation = relation;
            state.slot = slot;
            state.lsn = t.last_data_lsn;
            state.epoch = t.schema_generation;
            state.reset_generation = t.reset_generation;
        } else {
            ensure!(
                snap["summary"]["postberg.intent_digest"]
                    == hex::encode(t.successor_transition_digest),
                EngineError::new("head is not the checkpointed successor")
            );
        }
        self.restore_dictionary_prepaid(t, &mut state, prepaid_dict)?;
        bind_dictionary(&mut state, meta, t.dict_generation)?;
        Ok(state)
    }
}
impl Coordinator {
    /// Parent-independent staged data can survive a trusted rewrite.
    /// Resolve keys against the new index before generating *any* DVs.
    pub(crate) fn refresh_external(&mut self) -> Result<()> {
        self.refresh_external_with(None, None)
    }
    pub(crate) fn refresh_external_with(
        &mut self,
        batch: Option<&publication::FrozenBatch>,
        admitted: Option<&mut Credits>,
    ) -> Result<()> {
        let Some(cp) = self.checkpoint().filter(|cp| cp.trusted()) else {
            return Ok(());
        };
        let meta = self.catalog.metadata().map_err(from_exn)?;
        let t = cp
            .table(&self.binding_id())
            .ok_or_raise(|| EngineError::new("unregistered destination"))?;
        ensure!(
            t.last_snapshot_id == self.state.id && meta["table-uuid"] == t.binding.table_uuid,
            EngineError::new("publication predecessor changed")
        );
        if postberg_iceberg::current(&meta) == self.state.id {
            return Ok(());
        }
        self.active = None;
        self.failed = true;
        // Treat reconciliation as a separately admitted phase: preserve
        // staged keys and lease, release obsolete runnable credits first,
        // include any required dictionary/path-map load in deadlock-aware
        // worker admission, and transfer the verified reconciled state
        // directly without reloading the newly adopted dictionary.
        let dict_budget = cp.reconcile_dict_budget(&meta, &t, true)?;
        let adopt_budget = cp.adopt_table_dir_budget();
        let recon_budget = crate::memory_budget()
            .recovery
            .max(adopt_budget.saturating_add(64 << 20))
            .saturating_add(dict_budget);
        let mut local_scratch;
        let recon_credits = if let Some(credits) = admitted {
            drop(std::mem::take(credits));
            *credits = Credits::worker(recon_budget)?;
            credits
        } else {
            local_scratch = Credits::worker(recon_budget)?;
            &mut local_scratch
        };
        let (_installed, mut state) = self.reconcile_for(
            &meta,
            &cp,
            &t,
            batch,
            Some(&self.state),
            Some(recon_credits),
            (dict_budget > 0).then_some(dict_budget),
        )?;
        state.masks.clear();
        let resident_need = Self::resident_bytes(&state);
        self.resident = Credits::default();
        self.resident = recon_credits.split(resident_need)?;
        self.state = state;
        self.failed = false;
        Ok(())
    }
    pub(crate) fn reconcile(
        &self,
        meta: &Value,
        cp: &Checkpoint,
        t: &TableCheckpoint,
    ) -> Result<TableCheckpoint> {
        Ok(self.reconcile_for(meta, cp, t, None, None, None, None)?.0)
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "reconciliation helper threads explicit checkpoint, target, and optional test/budget hooks"
    )]
    fn reconcile_for(
        &self,
        meta: &Value,
        cp: &Checkpoint,
        t: &TableCheckpoint,
        batch: Option<&publication::FrozenBatch>,
        known_anchor: Option<&State>,
        recon_credits: Option<&mut Credits>,
        prepaid_dict: Option<usize>,
    ) -> Result<(TableCheckpoint, State)> {
        let store = self.catalog.store();
        let dir = if let Some((pool, _)) = &self.buffer.spool {
            crate::LockedTempDir::new_in(&pool.dir)?
        } else {
            crate::LockedTempDir::new()?
        };
        let owned_old;
        let old = if let Some(anchor) = known_anchor {
            anchor
        } else {
            owned_old = cp.load_anchor_prepaid(&*store, meta, t, prepaid_dict)?;
            &owned_old
        };
        let table = self.relation.id;
        let expected = self.index.cursor(table).map_err(from_exn)?;
        if expected == cursor(old) {
            parity(
                &*self.index,
                table,
                physical(&*store, old, &self.relation, &BTreeSet::new(), dir.path())?,
            )?;
        }
        let donor_limit = recon_credits
            .as_deref()
            .map(|c| c.bytes().saturating_sub(prepaid_dict.unwrap_or(0)));
        let mut state = cp.verify_segments(
            &*store,
            meta,
            t,
            dir.path(),
            Some(old),
            prepaid_dict,
            donor_limit,
        )?;
        ensure!(
            state.lsn == t.last_data_lsn && state.relation == old.relation,
            EngineError::new("unresolved own publication")
        );
        let snap = snapshot(meta, state.id)?;
        bind_dictionary(
            &mut state,
            meta,
            t.dict_generation
                .checked_add(1)
                .ok_or_raise(|| EngineError::new("generation exhausted"))?,
        )?;
        let file = physical(
            &*store,
            &state,
            &self.relation,
            &BTreeSet::new(),
            dir.path(),
        )?;
        let mut donor = recon_credits;
        if let Some(batch) = batch {
            let mut view = state.clone();
            view.masks.clear();
            let view_need = Self::resident_bytes(&view);
            let credits = if let Some(admitted) = donor.as_deref_mut() {
                admitted.split(view_need)?
            } else {
                Self::reserve_state(&view, &self.relation)?
            };
            batch.publish_view(Arc::new(view), credits);
        }
        self.index
            .rebuild_if(table, expected, cursor(&state), &mut |emit| {
                scan_budgeted(
                    &*store,
                    &state,
                    &self.relation,
                    Some(dir.path()),
                    Some(RECONCILE_SCAN_MEMORY),
                    |pk, _, loc, _| emit(pk, loc).map_err(from_exn),
                )
                .map_err(to_index)
            })
            .map_err(from_exn)?;
        parity(&*self.index, table, file)?;
        let latest = self.catalog.metadata().map_err(from_exn)?;
        drop(dir);
        ensure!(
            latest["table-uuid"] == t.binding.table_uuid
                && postberg_iceberg::head(&latest).map_err(from_exn)? == Some(state.id),
            EngineError::new("head changed during reconciliation")
        );
        let installed = cp.adopt_with_credits(t, &state, snap, donor)?;
        Ok((installed, state))
    }
}
