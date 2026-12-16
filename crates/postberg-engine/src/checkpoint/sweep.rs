// Copyright 2026 Postberg Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Only the checkpoint owner may collect a destination. Readers and
//! staged objects share the root CAS with publication and epoch changes.
use std::collections::BTreeSet;

use exn::OptionExt;
use exn::ResultExt;
use exn::ensure;
use postberg_iceberg::ValidatedManifestCache;
use postberg_iceberg::collect_validated_snapshot_paths;
use postberg_iceberg::owned_path;

use super::*;
use crate::EngineError;
use crate::Result;
use crate::error::from_exn;
use crate::error::to_iceberg;

const SWEEP_INVENTORY_LIMIT: usize = 64 << 20;
const SWEEP_SLAB: usize = 64 << 10;

struct SweepBudget {
    limit: usize,
    used: usize,
    reserved: Vec<Credits>,
    reserved_bytes: usize,
}

impl SweepBudget {
    fn new(cap: usize) -> Self {
        Self {
            limit: cap.min(Credits::available()),
            used: 0,
            reserved: vec![],
            reserved_bytes: 0,
        }
    }

    fn remaining(&self) -> usize {
        self.limit.saturating_sub(self.used)
    }

    fn charge(&mut self, bytes: usize) -> Result<()> {
        let next = self
            .used
            .checked_add(bytes)
            .ok_or_raise(|| EngineError::new("GC inventory overflow"))?;
        ensure!(
            next <= self.limit,
            EngineError::new("GC inventory exceeds memory budget")
        );
        while self.reserved_bytes < next {
            let chunk = (next - self.reserved_bytes)
                .max(SWEEP_SLAB)
                .min(self.limit - self.reserved_bytes);
            let slab = Credits::reserve(chunk)
                .or_raise(|| EngineError::new("GC inventory exceeds memory budget"))?;
            self.reserved_bytes = self.reserved_bytes.saturating_add(chunk);
            self.reserved.push(slab);
        }
        self.used = next;
        Ok(())
    }
}

#[derive(Default)]
struct Marks {
    exact: BTreeSet<String>,
    prefixes: BTreeSet<String>,
    readers: BTreeSet<u64>,
    snapshots: BTreeSet<u64>,
}
impl Marks {
    fn insert_exact(&mut self, path: String, budget: &mut SweepBudget) -> Result<()> {
        if !self.exact.contains(&path) {
            budget.charge(path.len().saturating_add(64))?;
            self.exact.insert(path);
        }
        Ok(())
    }
    fn lease(&mut self, l: &Lease, budget: &mut SweepBudget) -> Result<()> {
        if let Some(id) = l.input_snapshot {
            self.readers.insert(id);
        }
        if let Some(id) = l.reader {
            self.readers.insert(id);
        }
        if !self.prefixes.contains(&l.data_prefix) {
            budget.charge(l.data_prefix.len().saturating_add(64))?;
            self.prefixes.insert(l.data_prefix.clone());
        }
        if !self.prefixes.contains(&l.metadata_prefix) {
            budget.charge(l.metadata_prefix.len().saturating_add(64))?;
            self.prefixes.insert(l.metadata_prefix.clone());
        }
        Ok(())
    }
    fn catalog(&mut self, store: &dyn Store, meta: &Value, budget: &mut SweepBudget) -> Result<()> {
        postberg_iceberg::validate_descriptor(meta).map_err(from_exn)?;
        ensure!(
            meta["location"].as_str().map(|p| p.trim_end_matches('/')) == Some(store.root()),
            EngineError::new("destination changed")
        );
        let mut cache = ValidatedManifestCache::with_budget(budget.remaining());
        for s in meta["snapshots"]
            .as_array()
            .ok_or_raise(|| EngineError::new("missing snapshot history"))?
        {
            let prev = cache.used();
            self.snapshots.insert(
                s["snapshot-id"]
                    .as_u64()
                    .ok_or_raise(|| EngineError::new("invalid snapshot"))?,
            );
            if let Some(cache_path) = s["summary"]["postberg.state"].as_str()
                && !self.exact.contains(cache_path)
            {
                cache
                    .charge(cache_path.len().saturating_add(64))
                    .map_err(from_exn)?;
                self.exact.insert(cache_path.into());
            }
            collect_validated_snapshot_paths(store, s, &mut cache, &mut self.exact)
                .map_err(from_exn)?;
            let delta = cache.used().saturating_sub(prev);
            if delta > 0 {
                budget.charge(delta)?;
            }
        }
        for reference in meta["refs"]
            .as_object()
            .into_iter()
            .flat_map(|r| r.values())
        {
            ensure!(
                reference["snapshot-id"]
                    .as_u64()
                    .is_some_and(|id| self.snapshots.contains(&id)),
                EngineError::new("unresolved catalog reference")
            );
        }
        Ok(())
    }
}
impl View {
    pub(super) fn check_pin(&self, binding: &Binding, id: u64) -> Result<()> {
        ensure!(
            !self.intents.keys().any(|key| {
                let lease = &self.leases[key];
                lease.binding.table_uuid == binding.table_uuid && lease.expiring.contains(&id)
            }),
            EngineError::new("snapshot pending expiration")
        );
        Ok(())
    }
}

impl Checkpoint {
    /// Under the managed lifecycle fence, abandon exactly the sweep whose
    /// owner was terminated and whose downstream DELETE requests were drained.
    /// Never resume an old list against a new mark set.
    pub fn abandon_sweep_after_drain(
        store: &dyn Store,
        slot: &SlotIncarnation,
        token: &str,
    ) -> Result<()> {
        let mut view = View::read(store)?.ok_or_raise(|| EngineError::new("missing checkpoint"))?;
        ensure!(
            SlotRecord::load(store, &view.root.slot_incarnation_sha256, Some(slot))?
                == slot.header(),
            EngineError::new("slot incarnation changed")
        );
        ensure!(
            view.root.sweeping.as_deref() == Some(token),
            EngineError::new("sweep fence mismatch")
        );
        view.root.writer_instance_id = uuid();
        view.root.sweeping = None;
        view.root.gc_acquisition = None;
        view.root.transition_id = uuid();
        view.root.checkpoint_version += 1;
        store
            .put_if_match(
                &format!("{}/root.json", store.root()),
                view.root.encode()?,
                &view.etag,
            )
            .map_err(from_exn)?;
        Ok(())
    }
    pub fn active_sweep(store: &dyn Store) -> Result<Option<String>> {
        Ok(View::read(store)?.and_then(|v| v.root.sweeping))
    }

    pub(crate) fn pins(&self, binding: &Binding) -> BTreeSet<u64> {
        self.view
            .lock()
            .unwrap()
            .leases
            .values()
            .filter(|l| l.binding.table_uuid == binding.table_uuid && l.retired.is_none())
            .filter_map(|l| l.reader.or(l.input_snapshot))
            .collect()
    }
    pub fn reader(&self, b: &Binding, cat: &dyn IcebergCatalog, id: u64) -> Result<String> {
        ensure!(id != 0, EngineError::new("invalid reader snapshot"));
        let token = uuid();
        let key = token.clone();
        let binding = b.clone();
        self.change(move |v, _| {
            ensure!(
                v.tables
                    .get(&binding.key())
                    .is_some_and(|t| t.binding == binding),
                EngineError::new("reader binding mismatch")
            );
            v.check_pin(&binding, id)?;
            v.leases.entry(key.clone()).or_insert_with(|| Lease {
                staged_at_ms: 0,
                protection_deadline_ms: 0,
                expiring: vec![],
                binding: binding.clone(),
                gc_epoch: v.root.gc_epoch,
                input_snapshot: None,
                reader: Some(id),
                retired: None,
                data_prefix: format!("reader/{key}"),
                metadata_prefix: format!("reader/{key}"),
                pending: None,
            });
            Ok(())
        })?;
        let result = (|| -> Result<()> {
            cat.acquire(id).map_err(from_exn)?;
            let meta = cat.metadata().map_err(from_exn)?;
            ensure!(
                meta["table-uuid"] == b.table_uuid,
                EngineError::new("reader UUID mismatch")
            );
            crate::reconcile::snapshot(&meta, id)?;
            Ok(())
        })();
        if let Err(e) = result {
            self.abandon(token)?;
            return Err(e);
        }
        Ok(token)
    }
    pub fn release_reader(&self, id: String) -> Result<()> {
        ensure!(
            self.view
                .lock()
                .unwrap()
                .leases
                .get(&id)
                .is_some_and(|l| l.reader.is_some()),
            EngineError::new("invalid reader")
        );
        self.abandon(id)
    }
    pub fn sweep(
        &self,
        b: &Binding,
        cat: &dyn IcebergCatalog,
        policy: Retention,
        after_capture: impl FnOnce() -> Result<()>,
    ) -> Result<Vec<String>> {
        let mut after = Some(after_capture);
        self.sweep_observed(b, cat, policy, |step| {
            if step == 3 {
                after.take().unwrap()()?;
            }
            Ok(())
        })
    }

    /// Report completion of each RFC §3.5 step. Steps 4–6 run under
    /// the writer barrier. An interruption leaves the durable fence held.
    pub fn sweep_observed(
        &self,
        b: &Binding,
        cat: &dyn IcebergCatalog,
        policy: Retention,
        completed: impl FnMut(u8) -> Result<()>,
    ) -> Result<Vec<String>> {
        self.sweep_with_budget(b, cat, policy, SWEEP_INVENTORY_LIMIT, completed)
    }

    pub fn sweep_with_budget(
        &self,
        b: &Binding,
        cat: &dyn IcebergCatalog,
        policy: Retention,
        inventory_budget: usize,
        mut completed: impl FnMut(u8) -> Result<()>,
    ) -> Result<Vec<String>> {
        policy.authorize_sweep().map_err(from_exn)?;
        if let Some(configured) = cat.retention() {
            configured.authorize_sweep().map_err(from_exn)?;
        }
        let initial = self.epoch(true)?;
        completed(1)?;
        let result = self.collect(&initial, b, cat, inventory_budget, &mut completed)?;
        let token = initial.sweeping;
        self.change(move |v, retry| {
            if retry && v.root.sweeping.is_none() {
                return Ok(());
            }
            ensure!(
                v.root.sweeping == token,
                EngineError::new("lost sweep ownership")
            );
            v.leases.retain(|_, l| l.retired.is_none());
            v.root.sweeping = None;
            v.root.gc_acquisition = None;
            Ok(())
        })?;
        completed(7)?;
        Ok(result)
    }
    fn collect(
        &self,
        initial: &CheckpointRoot,
        b: &Binding,
        cat: &dyn IcebergCatalog,
        inventory_budget: usize,
        completed: &mut impl FnMut(u8) -> Result<()>,
    ) -> Result<Vec<String>> {
        let mut budget = SweepBudget::new(inventory_budget);
        let mut marks = Marks::default();
        let (leases, _): (Manifest<Lease>, _) =
            load_map(&*self.store, "leases", &initial.lease_manifest_sha256)?;
        let (tables, _): (Manifest<TableCheckpoint>, _) =
            load_map(&*self.store, "tables", &initial.table_manifest_sha256)?;
        let (intents, _): (Manifest<Hash>, _) =
            load_map(&*self.store, "intents", &initial.intent_manifest_sha256)?;
        let table = tables
            .get(&b.key())
            .ok_or_raise(|| EngineError::new("missing GC binding"))?;
        ensure!(
            table.binding == *b,
            EngineError::new("wrong sweep destination")
        );
        if table.last_snapshot_id != 0 {
            marks.readers.insert(table.last_snapshot_id);
        }
        for l in leases
            .values()
            .filter(|l| l.binding.table_uuid == b.table_uuid)
        {
            marks.lease(l, &mut budget)?;
        }
        for (id, hash) in intents {
            let p: Prepared = checked(
                &*self.store,
                &self.intent_path(&id),
                "prepared",
                &hash,
                &mut Credits::default(),
            )?;
            ensure!(
                leases.contains_key(&id),
                EngineError::new("intent without staging protection")
            );
            for uri in p.staged_object_uris {
                marks.insert_exact(uri, &mut budget)?;
            }
        }
        completed(2)?;
        let meta = cat.metadata().map_err(from_exn)?;
        ensure!(
            meta["table-uuid"] == b.table_uuid,
            EngineError::new("wrong catalog UUID")
        );
        let store = cat.store();
        marks.catalog(&*store, &meta, &mut budget)?;
        let mut candidates = vec![];
        // Only Postberg staging namespaces, never catalog metadata JSON,
        // foreign objects, checkpoint pages or arbitrary neighboring keys.
        for (folder, extensions) in [
            ("data", &["parquet", "puffin"][..]),
            ("metadata", &["avro"][..]),
        ] {
            let prefix = format!("{}/{folder}/postberg/", store.root());
            store
                .for_each_prefix(&prefix, &mut |path| {
                    let name = path.strip_prefix(&prefix).ok_or_raise(|| {
                        postberg_iceberg::IcebergError::new("listing escaped prefix")
                    })?;
                    ensure!(
                        owned_path(store.root(), &path),
                        postberg_iceberg::IcebergError::new("unsafe deletion path")
                    );
                    let Some(token) = name.get(..36) else {
                        return Ok(());
                    };
                    if !name.contains('/')
                        && name.as_bytes().get(36) == Some(&b'-')
                        && Uuid::parse_str(token).is_ok()
                        && extensions
                            .iter()
                            .any(|ext| name.ends_with(&format!(".{ext}")))
                        && self
                            .store
                            .get_with_etag(&self.allocation_path(token), 128)?
                            .is_some_and(|(owner, _)| owner.as_ref() == b.table_uuid.as_bytes())
                        && !marks.exact.contains(&path)
                        && !marks.prefixes.iter().any(|p| path.starts_with(p))
                    {
                        budget
                            .charge(path.len().saturating_add(size_of::<String>()))
                            .map_err(to_iceberg)?;
                        candidates.push(path);
                    }
                    Ok(())
                })
                .map_err(from_exn)?;
        }
        completed(3)?;
        // The final barrier excludes registration between validation and
        // physical deletion. Retired registrations are still in this root.
        let _writer = self.writer.lock().unwrap();
        let fresh = View::read(&*self.store)?
            .ok_or_raise(|| EngineError::new("lost checkpoint during sweep"))?;
        ensure!(
            fresh.root.sweeping == initial.sweeping
                && fresh.root.writer_instance_id == initial.writer_instance_id
                && fresh.root.gc_epoch == initial.gc_epoch,
            EngineError::new("GC owner changed")
        );
        for l in fresh
            .leases
            .values()
            .filter(|l| l.binding.table_uuid == b.table_uuid)
        {
            marks.lease(l, &mut budget)?;
        }
        completed(4)?;
        let latest = cat.metadata().map_err(from_exn)?;
        ensure!(
            latest["table-uuid"] == b.table_uuid,
            EngineError::new("destination changed")
        );
        if latest != meta {
            marks.catalog(&*store, &latest, &mut budget)?;
        }
        ensure!(
            marks.readers.is_subset(&marks.snapshots),
            EngineError::new("expired reader or recovery anchor, sweep abandoned")
        );
        completed(5)?;
        let mut deleted = vec![];
        for path in candidates {
            if !marks.exact.contains(&path) && !marks.prefixes.iter().any(|p| path.starts_with(p)) {
                store.delete(&path).map_err(from_exn)?;
                deleted.push(path);
            }
        }
        completed(6)?;
        Ok(deleted)
    }
}
