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

//! The coordinator is the only writer. A compaction plan owns immutable file
//! references and can run on any worker without a borrow or lock on ingestion.
pub mod admission;
pub mod backfill;
mod buffer;
pub mod checkpoint;
mod compact;
pub mod cutover;
mod error;
mod files;
mod publication;
mod resources;
pub use resources::*;
mod reconcile;
mod runs;
mod schema;
mod tier;
use std::collections::BTreeMap;
use std::sync::Arc;

pub use buffer::*;
pub use compact::*;
pub use error::EngineError;
pub use error::Result;
use error::failure;
pub use error::find_error;
use error::from_exn;
use exn::OptionExt;
use exn::bail;
use exn::ensure;
use files::*;
use postberg_iceberg::DataFile;
use postberg_iceberg::IcebergCatalog;
use postberg_iceberg::Roaring64Bitmap;
use postberg_iceberg::State;
use postberg_iceberg::Store;
use postberg_index::Cursor;
use postberg_index::EncodedPk;
use postberg_index::IndexOp;
use postberg_index::PkIndex;
use postberg_index::RowLocation;
use postberg_pg::Event;
use postberg_pg::PgTuple;
use postberg_pg::Relation;
pub use publication::*;
pub use runs::RowRemapTable;
pub use tier::*;

#[derive(Clone, Copy, PartialEq, Eq, Default, Debug)]
pub enum Crash {
    #[default]
    None,
    AfterLease,
    BeforeCatalog,
    AfterCatalog,
    AfterIndex,
}
fn bind_dictionary(s: &mut State, meta: &serde_json::Value, generation: u64) -> Result<()> {
    use sha2::Digest;
    let mut hash = sha2::Sha256::new();
    hash.update(
        meta["table-uuid"]
            .as_str()
            .ok_or_raise(|| EngineError::new("missing table UUID"))?,
    );
    hash.update(generation.to_be_bytes());
    hash.update(s.next_file.to_be_bytes());
    for (id, f) in &s.files {
        hash.update(id.to_be_bytes());
        hash.update(f.lsn.to_be_bytes());
        hash.update((f.path.len() as u64).to_be_bytes());
        hash.update(f.path.as_bytes());
    }
    s.index_identity = hash.finalize().into();
    Ok(())
}
fn cursor(s: &State) -> Cursor {
    Cursor {
        lsn: s.lsn,
        snapshot: s.id,
        dictionary: s.index_identity,
    }
}
pub struct Coordinator {
    catalog: Arc<dyn IcebergCatalog>,
    index: Arc<dyn PkIndex>,
    state: State,
    resident: Credits,
    relation: Relation,
    buffer: Window,
    publication: PublicationCoordinator,
    reset_generation: u64,
    truncate: bool,
    dirty: bool,
    active: Option<Active>,
    limits: CompactionLimits,
    failed: bool,
    ack: u64,
}
impl Coordinator {
    pub fn open(
        catalog: Arc<dyn IcebergCatalog>,
        index: Arc<dyn PkIndex>,
        source: Option<Relation>,
        slot: &str,
        version: u8,
    ) -> Result<Self> {
        Self::initialize(catalog, index, source, slot, version, false)
    }
    /// Startup of a managed writer. Defer all local index repair until
    /// catalog ancestry and the protected dictionary have been verified.
    pub fn open_managed(
        catalog: Arc<dyn IcebergCatalog>,
        index: Arc<dyn PkIndex>,
        source: Option<Relation>,
        slot: &str,
        version: u8,
        cp: Arc<checkpoint::Checkpoint>,
        binding: checkpoint::Binding,
    ) -> Result<Self> {
        Self::open_managed_with_spool(catalog, index, source, slot, version, cp, binding, None)
    }
    /// Startup of a managed writer using a configured spill pool for startup
    /// reconciliation and cold recovery scans.
    #[expect(
        clippy::too_many_arguments,
        reason = "public constructor keeps explicit managed-writer dependencies flat for callers"
    )]
    pub fn open_managed_with_spool(
        catalog: Arc<dyn IcebergCatalog>,
        index: Arc<dyn PkIndex>,
        source: Option<Relation>,
        slot: &str,
        version: u8,
        cp: Arc<checkpoint::Checkpoint>,
        binding: checkpoint::Binding,
        spool: Option<(SpillPool, usize)>,
    ) -> Result<Self> {
        // A first-snapshot PREPARED intent can survive loss of the COPY
        // stream and all decoder state. Its exact request contains the
        // schema needed to reopen the still-empty catalog.
        let source = if source.is_none()
            && let Some(t) = cp.table(&binding.key())
            && t.last_snapshot_id == 0
            && let Some(p) = cp.pending(&t.binding)?
        {
            let updates = p.exact_replayable_commit_request["updates"]
                .as_array()
                .ok_or_raise(|| EngineError::new("missing intent updates"))?;
            let relation = updates
                .iter()
                .find_map(|u| u["snapshot"]["summary"]["postberg.relation"].as_str())
                .ok_or_raise(|| EngineError::new("missing bootstrap relation"))?;
            Some(serde_json::from_str(relation).map_err(failure)?)
        } else {
            source
        };
        let source = if let Some(t) = cp.table(&binding.key())
            && t.last_snapshot_id != 0
        {
            let meta = catalog.metadata().map_err(from_exn)?;
            let snap = reconcile::snapshot(&meta, t.last_snapshot_id)?;
            let relation = if let Some((rel, _)) = cp.anchor_context(&t, snap)? {
                serde_json::from_value(rel).map_err(failure)?
            } else {
                serde_json::from_str(
                    snap["summary"]["postberg.relation"]
                        .as_str()
                        .ok_or_raise(|| EngineError::new("missing anchor relation"))?,
                )
                .map_err(failure)?
            };
            Some(relation)
        } else {
            source
        };
        let mut c = Self::initialize(catalog, index, source, slot, version, true)?;
        if let Some((pool, threshold)) = spool {
            c.use_spill_pool(pool, threshold);
        }
        let mut binding = binding;
        let metadata = Credits::catalog()?;
        let meta = c.catalog.metadata().map_err(from_exn)?;
        ensure!(
            binding.table_uuid.is_empty() || meta["table-uuid"] == binding.table_uuid,
            EngineError::new("destination table UUID mismatch")
        );
        binding.table_uuid = meta["table-uuid"]
            .as_str()
            .ok_or_raise(|| EngineError::new("missing table UUID"))?
            .into();
        drop(meta);
        drop(metadata);
        c.bind(cp, binding)?;
        Ok(c)
    }
    /// Open or resume a managed table in initial-backfill (`Generation::Building`)
    /// mode, ensuring the destination catalog table exists and its real `table-uuid`
    /// is populated on `binding` before registering the `Building` checkpoint entry.
    #[expect(
        clippy::too_many_arguments,
        reason = "public constructor keeps explicit managed-writer dependencies flat for callers"
    )]
    pub fn open_initial_backfill_with_spool(
        catalog: Arc<dyn IcebergCatalog>,
        index: Arc<dyn PkIndex>,
        source: Option<Relation>,
        slot: &str,
        version: u8,
        cp: Arc<checkpoint::Checkpoint>,
        binding: checkpoint::Binding,
        start_wal_lsn: u64,
        spool: Option<(SpillPool, usize)>,
    ) -> Result<(Self, checkpoint::TableCheckpoint)> {
        let mut c = Self::initialize(catalog, index, source, slot, version, true)?;
        if let Some((pool, threshold)) = spool {
            c.use_spill_pool(pool, threshold);
        }
        let mut binding = binding;
        let metadata = Credits::catalog()?;
        let meta = c.catalog.metadata().map_err(from_exn)?;
        ensure!(
            binding.table_uuid.is_empty() || meta["table-uuid"] == binding.table_uuid,
            EngineError::new("destination table UUID mismatch")
        );
        binding.table_uuid = meta["table-uuid"]
            .as_str()
            .ok_or_raise(|| EngineError::new("missing table UUID"))?
            .into();
        drop(meta);
        drop(metadata);
        let key = binding.key();
        let _ = cp.begin_initial_backfill(binding.clone(), start_wal_lsn)?;
        c.bind(cp.clone(), binding)?;
        // Reload after `bind()` so crash recovery returns the reconciled partial-coverage cursor
        // rather than the stale pre-reconciliation snapshot.
        let table_cp = cp
            .table(&key)
            .ok_or_raise(|| EngineError::new("missing table checkpoint after bind"))?;
        Ok((c, table_cp))
    }
    fn initialize(
        catalog: Arc<dyn IcebergCatalog>,
        index: Arc<dyn PkIndex>,
        source: Option<Relation>,
        slot: &str,
        version: u8,
        managed: bool,
    ) -> Result<Self> {
        ensure!(
            matches!(version, 2 | 3),
            EngineError::new("expected Iceberg version 2 or 3")
        );
        let _metadata = Credits::catalog()?;
        let loaded = if managed {
            let meta = catalog.metadata().map_err(from_exn)?;
            postberg_iceberg::check_postberg_ownership(catalog.store().root(), &meta)
                .map_err(from_exn)?;
            // Only the relation is needed before bind. Decode immutable
            // manifests once, after pending proposals have been resolved.
            if let Some(id) = postberg_iceberg::head(&meta).map_err(from_exn)? {
                let snapshot = meta["snapshots"]
                    .as_array()
                    .ok_or_raise(|| EngineError::new("missing snapshots"))?
                    .iter()
                    .find(|s| s["snapshot-id"] == id)
                    .ok_or_raise(|| EngineError::new("missing snapshot"))?;
                Some(State {
                    id,
                    version,
                    slot: slot.into(),
                    relation: if let Some(rel) = &source {
                        serde_json::to_value(rel).map_err(failure)?
                    } else {
                        serde_json::from_str(
                            snapshot["summary"]["postberg.relation"]
                                .as_str()
                                .ok_or_raise(|| EngineError::new("missing relation"))?,
                        )
                        .map_err(failure)?
                    },
                    ..Default::default()
                })
            } else {
                None
            }
        } else {
            catalog.load().map_err(from_exn)?
        };
        let mut state = loaded.unwrap_or_else(|| State {
            slot: slot.into(),
            version,
            ..State::default()
        });
        if state.version != version || state.slot != slot {
            let meta = catalog.metadata().map_err(from_exn)?;
            postberg_iceberg::check_postberg_ownership(catalog.store().root(), &meta)
                .map_err(from_exn)?;
        }
        ensure!(
            state.version == version && state.slot == slot,
            EngineError::new("slot or version mismatch")
        );
        let relation = if state.id == 0 {
            let relation = schema::evolve(
                &mut state,
                source.ok_or_raise(|| EngineError::new("initial schema required"))?,
            )?;
            catalog.prepare(&state).map_err(from_exn)?;
            relation
        } else {
            serde_json::from_value(state.relation.clone()).map_err(failure)?
        };
        let mut this = Self {
            catalog,
            index,
            resident: Self::reserve_state(&state, &relation)?,
            state,
            relation,
            buffer: Window::default(),
            publication: Default::default(),
            reset_generation: 0,
            truncate: false,
            dirty: false,
            active: None,
            limits: Default::default(),
            failed: false,
            ack: 0,
        };
        if !managed {
            this.recover_loaded()?;
        }
        Ok(this)
    }
    pub fn recover(&mut self) -> Result<()> {
        if self.checkpoint().is_some() {
            return self.recover_bound();
        }
        self.failed = true;
        if let Some(head) = self.catalog.load().map_err(from_exn)? {
            self.relation = serde_json::from_value(head.relation.clone()).map_err(failure)?;
            self.resident = Self::reserve_state(&head, &self.relation)?;
            self.state = head;
        } else {
            ensure!(self.state.id == 0, EngineError::new("lost catalog head"));
        }
        self.recover_loaded()
    }
    fn recover_loaded(&mut self) -> Result<()> {
        let _metadata = Credits::catalog()?;
        let meta = self.catalog.metadata().map_err(from_exn)?;
        postberg_iceberg::check_postberg_ownership(self.catalog.store().root(), &meta)
            .map_err(from_exn)?;
        if self.state.id != 0 {
            bind_dictionary(&mut self.state, &meta, 0)?;
        }
        let table = self.relation.id;
        let c = cursor(&self.state);
        let local = self.index.cursor(table).map_err(from_exn)?;
        let spool_dir = self
            .buffer
            .spool
            .as_ref()
            .map(|(pool, _)| pool.dir.as_path());
        if self.state.id == 0 || self.state.raw_dictionary {
            rebuild(
                &*self.index,
                &*self.catalog.store(),
                &self.state,
                &self.relation,
                spool_dir,
            )?;
        } else if local != c {
            let mut previous = if local.snapshot != 0 && self.state.id != 0 {
                self.catalog.historical(local.snapshot).map_err(from_exn)?
            } else {
                None
            };
            if let Some(old) = &mut previous {
                bind_dictionary(old, &meta, 0)?;
            }
            if previous.as_ref().is_none_or(|s| {
                cursor(s) != local
                    || s.raw_dictionary
                    || s.files
                        .iter()
                        .any(|(id, f)| self.state.files.get(id).is_none_or(|n| n.path != f.path))
            }) || self
                .state
                .files
                .values()
                .map(|f| f.count as u128)
                .sum::<u128>()
                > 65536
            {
                rebuild(
                    &*self.index,
                    &*self.catalog.store(),
                    &self.state,
                    &self.relation,
                    spool_dir,
                )?;
            } else {
                match repair(
                    self.catalog.store().as_ref(),
                    &self.state,
                    &self.relation,
                    previous.as_ref(),
                    spool_dir,
                )? {
                    RepairPlan::Incremental(ops) => {
                        self.index
                            .apply_batch(table, &ops, c, false)
                            .map_err(from_exn)?;
                    }
                    RepairPlan::RebuildRequired => {
                        rebuild(
                            &*self.index,
                            &*self.catalog.store(),
                            &self.state,
                            &self.relation,
                            spool_dir,
                        )?;
                    }
                }
            }
        }
        // Unmanaged raw recovery also loads masks for the rebuild only.
        self.state.masks.clear();
        let released = self.resident.bytes() - Self::resident_bytes(&self.state);
        drop(self.resident.split(released)?);
        self.buffer.clear();
        self.publication = PublicationCoordinator::default();
        self.publication.current_published_batch_id = self.state.sequence;
        self.reset_generation = self.state.reset_generation;
        self.truncate = false;
        self.active = None;
        self.dirty = false;
        self.ack = c.lsn;
        self.failed = false;
        Ok(())
    }
    pub fn acknowledged(&self) -> u64 {
        self.ack
    }
    pub fn state(&self) -> &State {
        &self.state
    }
    pub fn catalog(&self) -> Arc<dyn IcebergCatalog> {
        self.catalog.clone()
    }
    pub fn relation(&self) -> &Relation {
        &self.relation
    }
    pub fn schema_dirty(&self) -> bool {
        self.dirty
    }
    pub fn index_metrics(&self) -> Option<postberg_index::IndexMetrics> {
        self.index.metrics()
    }
    pub fn index_identity_ptr(&self) -> usize {
        Arc::as_ptr(&self.index).cast::<()>() as usize
    }
    pub fn live(&self) -> Result<BTreeMap<EncodedPk, PgTuple>> {
        self.catalog.acquire(self.state.id).map_err(from_exn)?;
        let mut rows = BTreeMap::new();
        scan(
            self.catalog.store().as_ref(),
            &self.state,
            &self.relation,
            |pk, row, _, _| {
                ensure!(
                    rows.insert(pk, row).is_none(),
                    EngineError::new("duplicate live key")
                );
                Ok(())
            },
        )?;
        Ok(rows)
    }
    pub fn insert(&mut self, row: PgTuple) -> Result<()> {
        ensure!(
            !row.contains(&postberg_pg::PgValue::Unchanged),
            EngineError::new("unresolved TOAST in insert")
        );
        self.buffer
            .push(key(&self.relation, &row)?, Mutation::Insert(row))?;
        Ok(())
    }
    pub fn delete(&mut self, row: &PgTuple) -> Result<()> {
        self.buffer
            .push(key(&self.relation, row)?, Mutation::Delete)?;
        Ok(())
    }
    /// Resolve the current full row for `key_row` from the in-memory overlay,
    /// in-flight publication, or committed Iceberg snapshot + PK index.
    ///
    /// Returns `Ok(None)` when the key is absent (deleted, truncated, or not yet written).
    pub fn resolve_committed_row(&mut self, key_row: &PgTuple) -> Result<Option<PgTuple>> {
        use buffer::RowLookup;
        let pk = key(&self.relation, key_row)?;
        match self.buffer.lookup_row(&pk)? {
            RowLookup::Present(row, _credits) => return Ok(Some(row)),
            RowLookup::Deleted => return Ok(None),
            RowLookup::Miss => {}
        }
        if self.truncate {
            return Ok(None);
        }
        let template = vec![postberg_pg::PgValue::Unchanged; self.relation.columns.len()];
        let store = self.catalog.store();
        {
            let mut spill = || self.buffer.reclaim();
            match self.publication.lookup_row(
                &*store,
                &self.state,
                &self.relation,
                &*self.index,
                &pk,
                &template,
                &mut spill,
            )? {
                RowLookup::Present(row, _credits) => return Ok(Some(row)),
                RowLookup::Deleted => return Ok(None),
                RowLookup::Miss => {}
            }
        }
        let Some(loc) = self.try_indexed_location(&pk)? else {
            return Ok(None);
        };
        let mut spill = || self.buffer.reclaim();
        let (row, _credits) = point_row(
            &*store,
            &self.state,
            &self.relation,
            loc,
            &pk,
            &template,
            &mut spill,
        )?;
        Ok(Some(row))
    }
    pub(crate) fn try_indexed_location(&self, pk: &EncodedPk) -> Result<Option<RowLocation>> {
        ensure!(
            !self.publication.frozen.is_empty()
                || self.index.cursor(self.relation.id).map_err(from_exn)? == cursor(&self.state),
            EngineError::new("stale TOAST index")
        );
        Ok(self
            .index
            .get_batch(self.relation.id, std::slice::from_ref(pk))
            .map_err(from_exn)?[0])
    }
    fn indexed_location(&self, pk: &EncodedPk) -> Result<RowLocation> {
        self.try_indexed_location(pk)?
            .ok_or_raise(|| EngineError::new("missing indexed TOAST row"))
    }
    pub fn update(
        &mut self,
        mut row: PgTuple,
        old: Option<&PgTuple>,
        key_only: bool,
    ) -> Result<()> {
        let old_key = self.prepare_update(&mut row, old, key_only)?;
        self.update_with_reclaim(row, old_key, &mut || Ok(false))
    }
    fn prepare_update(
        &self,
        row: &mut PgTuple,
        old: Option<&PgTuple>,
        key_only: bool,
    ) -> Result<EncodedPk> {
        use postberg_pg::PgValue as V;
        let old_key = key(&self.relation, old.unwrap_or(row))?;
        let full = old.filter(|_| !key_only);
        for (i, v) in row.iter_mut().enumerate() {
            if *v == V::Unchanged
                && let Some(value) = full.and_then(|r| r.get(i)).filter(|v| **v != V::Unchanged)
            {
                *v = value.clone();
            }
        }
        Ok(old_key)
    }
    fn update_with_reclaim(
        &mut self,
        mut row: PgTuple,
        old_key: EncodedPk,
        spill_sibling: &mut dyn FnMut() -> Result<bool>,
    ) -> Result<()> {
        use postberg_pg::PgValue as V;
        let _toast;
        if row.contains(&V::Unchanged) {
            let (base, mut credits) = if let Some(r) = self.buffer.resolve(&old_key)? {
                r
            } else {
                ensure!(!self.truncate, EngineError::new("TOAST after truncate"));
                let store = self.catalog.store();
                let mut spill = || Ok(spill_sibling()? || self.buffer.reclaim()?);
                if let Some(r) = self.publication.resolve(
                    &*store,
                    &self.state,
                    &self.relation,
                    &*self.index,
                    &old_key,
                    &row,
                    &mut spill,
                )? {
                    r
                } else {
                    let loc = self.indexed_location(&old_key)?;
                    point_row(
                        &*store,
                        &self.state,
                        &self.relation,
                        loc,
                        &old_key,
                        &row,
                        &mut || Ok(spill_sibling()? || self.buffer.reclaim()?),
                    )?
                }
            };
            // Move only the missing values and keep their share of the
            // read reservation until the overlay takes ownership.
            let before = row_bytes(&row);
            ensure!(
                base.len() == row.len(),
                EngineError::new("TOAST row width mismatch")
            );
            for (v, value) in row.iter_mut().zip(base) {
                if *v == V::Unchanged {
                    ensure!(value != V::Unchanged, EngineError::new("unresolved TOAST"));
                    *v = value;
                }
            }
            _toast = credits.split(row_bytes(&row) - before)?;
        }
        let new_key = key(&self.relation, &row)?;
        if old_key != new_key {
            self.buffer.push(old_key, Mutation::Delete)?;
            self.buffer.push(new_key, Mutation::Insert(row))?;
        } else {
            self.buffer.push(new_key, Mutation::Update(row))?;
        }
        Ok(())
    }
    pub fn truncate(&mut self) {
        if !self.truncate {
            self.reset_generation += 1;
        }
        self.truncate = true;
        self.buffer.clear();
        self.active = None;
    }
    pub fn evolve(&mut self, rel: Relation) -> Result<()> {
        let mut next = self.state.clone();
        let rel = schema::evolve(&mut next, rel)?;
        if self.relation != rel {
            let schema_changed = self.relation.columns != rel.columns
                || self.relation.attnum_field_ids != rel.attnum_field_ids;
            if schema_changed {
                ensure!(
                    self.publication.frozen.is_empty(),
                    EngineError::new("schema change while a prior publication batch is in flight")
                );
                if !self.buffer.is_empty() {
                    self.buffer.project_rows(&self.relation, &rel)?;
                }
                self.dirty = true;
                self.active = None;
            }
            self.resident = Self::reserve_state(&next, &rel)?;
            self.state = next;
            self.relation = rel;
        }
        Ok(())
    }
    pub fn apply(&mut self, event: Event) -> Result<()> {
        self.apply_with_reclaim(event, None, || Ok(false))
    }
    /// On cold TOAST pressure, spill one sibling overlay per call. Return
    /// false when none remain. Replay must never join a publication here.
    pub fn apply_with_reclaim(
        &mut self,
        event: Event,
        replay: Option<&mut Credits>,
        mut spill_sibling: impl FnMut() -> Result<bool>,
    ) -> Result<()> {
        let id = self.relation.id;
        match event {
            Event::Relation(mut r) if r.id == id => {
                // Catalog-resolved relations carry authoritative pg_attnum (> 0)
                // and validated initial_default metadata, so they evolve safely.
                // Raw unresolved wire relations (attnum == 0) have no incarnation
                // or default proof and permit only an unchanged wire signature.
                if !r.columns.is_empty() && r.columns.iter().all(|c| c.attnum > 0) {
                    self.evolve(r)?;
                } else {
                    if r.identity == b'f' {
                        for (c, old) in r.columns.iter_mut().zip(&self.relation.columns) {
                            c.key = old.key;
                        }
                    }
                    for (c, old) in r.columns.iter_mut().zip(&self.relation.columns) {
                        c.id = old.id;
                        c.attnum = old.attnum;
                        c.initial_default = old.initial_default.clone();
                    }
                    r.attnum_field_ids = self.relation.attnum_field_ids.clone();
                    r.relfilenode = self.relation.relfilenode;
                    r.pk_attnums = self.relation.pk_attnums.clone();
                    let mut prior = self.relation.clone();
                    prior.identity = r.identity;
                    ensure!(
                        r == prior && matches!(r.identity, b'd' | b'f'),
                        EngineError::new("unproven DDL or identity change requires resnapshot")
                    );
                }
            }
            Event::Insert { rel, new } if rel == id => {
                self.insert(self.relation.values(&new).map_err(from_exn)?)?
            }
            Event::Update {
                rel,
                new,
                old,
                key_only,
            } if rel == id => {
                let mut row = self.relation.values(&new).map_err(from_exn)?;
                drop(new);
                let old_key = {
                    let old = old
                        .map(|t| self.relation.values(&t).map_err(from_exn))
                        .transpose()?;
                    self.prepare_update(&mut row, old.as_ref(), key_only)?
                };
                // Both wire tuples and the FULL before-image are gone.
                // Only the merged row and its old key span a cold TOAST read.
                if let Some(credits) = replay {
                    credits.resize_scratch(row_bytes(&row) + old_key.0.capacity())?;
                }
                self.update_with_reclaim(row, old_key, &mut spill_sibling)?
            }
            Event::Delete { rel, old, .. } if rel == id => {
                self.delete(&self.relation.values(&old).map_err(from_exn)?)?
            }
            Event::Truncate { relations, .. } if relations.contains(&id) => self.truncate(),
            _ => {}
        }
        Ok(())
    }
}
