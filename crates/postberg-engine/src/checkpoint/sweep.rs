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
const ALLOCATION_CACHE_LIMIT: usize = 4096;
const PRUNE_BATCH_LIMIT: usize = 256;

fn is_deferrable_online_expire_conflict(err: &exn::Exn<EngineError>) -> bool {
    if crate::find_error::<postberg_iceberg::CatalogRejection>(err).is_some() {
        return true;
    }
    let msg = err.to_string();
    msg.contains("cannot expire snapshots while an intent is pending")
        || msg.contains("snapshot pinned during expiration selection")
}

fn is_uncertain_delete_error(err: &exn::Exn<postberg_iceberg::IcebergError>) -> bool {
    matches!(
        postberg_iceberg::find_error::<postberg_iceberg::AimdError>(err),
        Some(
            postberg_iceberg::AimdError::UnknownOutcome { .. }
                | postberg_iceberg::AimdError::DeadlineExceeded { .. }
        )
    )
}

/// Summary of work performed by a table garbage collection pass.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct GcReport {
    pub expired_snapshots: Vec<u64>,
    pub deleted_objects: Vec<String>,
    pub deleted_metadata_files: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MetadataNamingScheme {
    /// Local / Hadoop naming: `v<version>.metadata.json`.
    LocalV,
    /// Standard Iceberg REST/S3 naming: `<version>-<uuid>.metadata.json`.
    VersionedUuid,
    /// Serverless S3-CAS naming: `v<version>-<uuid>.metadata.json`.
    VVersionedUuid,
}

/// Parse an Iceberg metadata filename into its monotonic version scheme and
/// numeric version. Returns `None` for non-versioned or arbitrary filenames
/// (such as operator backups or opaque catalog-assigned names).
fn parse_versioned_metadata_name(name: &str) -> Option<(MetadataNamingScheme, u64)> {
    let stem = name.strip_suffix(".metadata.json")?;
    if let Some(after_v) = stem.strip_prefix('v') {
        if !after_v.is_empty() && after_v.bytes().all(|b| b.is_ascii_digit()) {
            return after_v
                .parse::<u64>()
                .ok()
                .map(|ver| (MetadataNamingScheme::LocalV, ver));
        }
        if let Some((prefix, rest)) = after_v.split_once('-')
            && !prefix.is_empty()
            && prefix.bytes().all(|b| b.is_ascii_digit())
            && Uuid::parse_str(rest).is_ok()
        {
            return prefix
                .parse::<u64>()
                .ok()
                .map(|ver| (MetadataNamingScheme::VVersionedUuid, ver));
        }
    }
    if let Some((prefix, rest)) = stem.split_once('-')
        && !prefix.is_empty()
        && prefix.bytes().all(|b| b.is_ascii_digit())
        && Uuid::parse_str(rest).is_ok()
    {
        return prefix
            .parse::<u64>()
            .ok()
            .map(|ver| (MetadataNamingScheme::VersionedUuid, ver));
    }
    None
}

fn insert_live(live: &mut BTreeSet<String>, key: String, budget: &mut SweepBudget) -> Result<()> {
    if !live.contains(&key) {
        budget.charge(key.len().saturating_add(64))?;
        live.insert(key);
    }
    Ok(())
}

/// Walk snapshot ancestry from `descendant` toward `ancestor`. If `ancestor`
/// is reached, every snapshot on the chain `descendant -> ... -> ancestor` is
/// inserted into `protected` and `Ok(true)` is returned. Returns `Ok(false)`
/// when `ancestor` is not reachable from `descendant`.
fn protect_ancestry_chain(
    graph: &std::collections::BTreeMap<u64, postberg_iceberg::SnapshotRetentionInfo>,
    descendant: u64,
    ancestor: u64,
    protected: &mut BTreeSet<u64>,
) -> Result<bool> {
    if descendant == ancestor {
        protected.insert(descendant);
        return Ok(true);
    }
    let mut chain = Vec::new();
    let mut visited = BTreeSet::new();
    let mut cursor = Some(descendant);
    while let Some(id) = cursor {
        ensure!(
            visited.insert(id),
            EngineError::new("cycle in snapshot ancestry")
        );
        chain.push(id);
        if id == ancestor {
            protected.extend(chain);
            return Ok(true);
        }
        let Some(info) = graph.get(&id) else {
            break;
        };
        cursor = info.parent_id;
    }
    Ok(false)
}

#[derive(Deserialize)]
struct ProofPageLink {
    previous: Option<Hash>,
}

fn collect_directory_paths<T: DeserializeOwned>(
    store: &dyn Store,
    kind: &str,
    hash: &Hash,
    live: &mut BTreeSet<String>,
    budget: &mut SweepBudget,
) -> Result<()> {
    insert_live(live, path(store, kind, hash), budget)?;
    let mut decoded = Credits::default();
    if let Directory::<T>::Shards(shards) = load(store, kind, hash, &mut decoded)? {
        for h in shards.values() {
            insert_live(live, path(store, kind, h), budget)?;
        }
    }
    Ok(())
}

fn collect_slot_paths(
    store: &dyn Store,
    hash: &Hash,
    live: &mut BTreeSet<String>,
    budget: &mut SweepBudget,
) -> Result<()> {
    insert_live(live, path(store, "slot", hash), budget)?;
    let mut decoded = Credits::default();
    let record: SlotRecord = load(store, "slot", hash, &mut decoded)?;
    for value in record.attribute_shards.values() {
        let mut h = [0u8; 32];
        hex::decode_to_slice(value, &mut h).map_err(failure)?;
        insert_live(live, path(store, "attributes", &h), budget)?;
    }
    Ok(())
}

fn collect_dict_chain(
    store: &dyn Store,
    start: Option<Hash>,
    live: &mut BTreeSet<String>,
    budget: &mut SweepBudget,
) -> Result<()> {
    let mut h = start;
    for _ in 0..32 {
        let Some(hash) = h else { break };
        let key = path(store, "dict", &hash);
        if live.contains(&key) {
            break;
        }
        insert_live(live, key, budget)?;
        let mut decoded = Credits::default();
        let dict: Dictionary = load(store, "dict", &hash, &mut decoded)?;
        h = dict.previous;
    }
    Ok(())
}

fn collect_cancellation_chain(
    store: &dyn Store,
    start: Option<Hash>,
    live: &mut BTreeSet<String>,
    budget: &mut SweepBudget,
) -> Result<()> {
    let mut h = start;
    let mut steps = 0usize;
    while let Some(hash) = h {
        steps += 1;
        ensure!(
            steps <= 1024,
            EngineError::new("cancellation chain too long")
        );
        let key = path(store, "cancellations", &hash);
        if live.contains(&key) {
            break;
        }
        insert_live(live, key, budget)?;
        let mut decoded = Credits::default();
        let page: ProofPageLink = load(store, "cancellations", &hash, &mut decoded)?;
        h = page.previous;
    }
    Ok(())
}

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
            !self.leases.values().any(|lease| {
                lease.retired.is_none()
                    && lease.binding.table_uuid == binding.table_uuid
                    && lease.expiring.contains(&id)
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
        let prior = view.clone();
        view.leases
            .retain(|id, l| view.intents.contains_key(id) || l.expiring.is_empty());
        view.root.writer_instance_id = uuid();
        view.root.sweeping = None;
        view.root.gc_acquisition = None;
        view.root.transition_id = uuid();
        view.root.checkpoint_version += 1;
        view.save(store, &prior)?;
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
        let mut allocation_cache: BTreeMap<String, bool> = BTreeMap::new();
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
                        && !marks.exact.contains(&path)
                        && !marks.prefixes.iter().any(|p| path.starts_with(p))
                    {
                        let owned = if let Some(&cached) = allocation_cache.get(token) {
                            cached
                        } else {
                            let is_owned = self
                                .store
                                .get_with_etag(&self.allocation_path(token), 128)?
                                .is_some_and(|(owner, _)| {
                                    owner.as_ref() == b.table_uuid.as_bytes()
                                });
                            if allocation_cache.len() < ALLOCATION_CACHE_LIMIT {
                                allocation_cache.insert(token.to_owned(), is_owned);
                            }
                            is_owned
                        };
                        if owned {
                            budget
                                .charge(path.len().saturating_add(size_of::<String>()))
                                .map_err(to_iceberg)?;
                            candidates.push(path);
                        }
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

    /// Release a previously acquired durable sweep fence once all fenced
    /// operations have completed cleanly.
    fn release_sweep_fence(&self, initial: &CheckpointRoot, retire_leases: bool) -> Result<()> {
        let token = initial.sweeping.clone();
        self.change(move |v, retry| {
            if retry && v.root.sweeping.is_none() {
                return Ok(());
            }
            ensure!(
                v.root.sweeping == token,
                EngineError::new("lost sweep ownership")
            );
            if retire_leases {
                v.leases.retain(|_, l| l.retired.is_none());
            }
            v.root.sweeping = None;
            v.root.gc_acquisition = None;
            Ok(())
        })?;
        Ok(())
    }

    /// Expire unreferenced historical Iceberg snapshots under exclusive Postberg
    /// retention ownership, always retaining the current head, all refs and
    /// their Iceberg branch retention windows, full reconciliation ancestry
    /// between the checkpoint and catalog head, active pins, the newest
    /// `min_snapshots_to_keep` snapshots (>= 1), and any snapshot younger than
    /// `max_snapshot_age_ms`.
    pub fn expire_snapshots(
        &self,
        b: &Binding,
        cat: &dyn IcebergCatalog,
        policy: Retention,
    ) -> Result<Vec<u64>> {
        policy.authorize_sweep().map_err(from_exn)?;
        if let Some(configured) = cat.retention() {
            configured.authorize_sweep().map_err(from_exn)?;
        }
        let initial = self.epoch(true)?;
        let expired = self.expire_snapshots_fenced(&initial, b, cat, policy)?;
        self.release_sweep_fence(&initial, false)?;
        Ok(expired)
    }

    fn expire_snapshots_fenced(
        &self,
        initial: &CheckpointRoot,
        b: &Binding,
        cat: &dyn IcebergCatalog,
        policy: Retention,
    ) -> Result<Vec<u64>> {
        let expire_policy = policy
            .expire_policy()
            .ok_or_raise(|| EngineError::new("retention policy does not permit expiration"))?;

        let (table_last_snapshot, pins) = {
            let view = self.view.lock().unwrap();
            let table = view
                .tables
                .get(&b.key())
                .ok_or_raise(|| EngineError::new("missing GC binding"))?;
            ensure!(
                table.binding == *b,
                EngineError::new("wrong expiration destination")
            );
            ensure!(
                !view
                    .intents
                    .keys()
                    .any(|id| view.leases.get(id).is_some_and(|l| l.binding == *b)),
                EngineError::new("cannot expire snapshots while an intent is pending")
            );
            let pins: BTreeSet<u64> = view
                .leases
                .values()
                .filter(|l| l.binding.table_uuid == b.table_uuid && l.retired.is_none())
                .filter_map(|l| l.reader.or(l.input_snapshot))
                .collect();
            (table.last_snapshot_id, pins)
        };

        let meta = cat.metadata().map_err(from_exn)?;
        if meta.is_null() {
            return Ok(vec![]);
        }
        postberg_iceberg::validate_descriptor(&meta).map_err(from_exn)?;
        ensure!(
            meta["table-uuid"] == b.table_uuid,
            EngineError::new("wrong catalog UUID")
        );

        let now = now_ms()?;
        let (graph, mut protected) =
            postberg_iceberg::snapshot_retention_graph(&meta, now).map_err(from_exn)?;
        if graph.is_empty() {
            return Ok(vec![]);
        }
        let head_id = postberg_iceberg::head(&meta).map_err(from_exn)?;
        if table_last_snapshot != 0 {
            protected.insert(table_last_snapshot);
            if let Some(head) = head_id {
                let reachable =
                    protect_ancestry_chain(&graph, head, table_last_snapshot, &mut protected)?;
                ensure!(
                    reachable,
                    EngineError::new("checkpoint snapshot is not an ancestor of catalog head")
                );
            }
        }
        for pin in &pins {
            protected.insert(*pin);
            if let Some(head) = head_id {
                let _ = protect_ancestry_chain(&graph, head, *pin, &mut protected)?;
            }
        }

        let mut ordered: Vec<(u64, u64, u64)> = graph
            .values()
            .map(|s| (s.sequence_number, s.timestamp_ms, s.id))
            .collect();
        // Sort newest-first so `min_snapshots_to_keep` always retains the latest history.
        ordered.sort_unstable_by(|a, b| b.cmp(a));

        let keep =
            usize::try_from(expire_policy.min_snapshots_to_keep.max(1)).unwrap_or(usize::MAX);
        let mut expired = Vec::new();
        for (idx, (_, ts, id)) in ordered.into_iter().enumerate() {
            if idx < keep || protected.contains(&id) {
                continue;
            }
            if expire_policy.max_snapshot_age_ms > 0
                && now.saturating_sub(ts) < expire_policy.max_snapshot_age_ms
            {
                continue;
            }
            expired.push(id);
        }
        if expired.is_empty() {
            return Ok(vec![]);
        }

        let request =
            postberg_iceberg::expire_snapshots_request(&meta, &expired).map_err(from_exn)?;

        // Persist the pending expiration set on a durable lease under the GC fence
        // before calling the catalog, mirroring Checkpoint::post admission and
        // uncertainty semantics so an ambiguous timeout prevents conflicting pins
        // and blocks drain()/handoff until explicitly drained.
        let open = self.admission.read().unwrap();
        ensure!(*open, EngineError::new("publisher drained"));
        let lease_id = format!("expire-{}", uuid());
        let expected_sweep = initial.sweeping.clone();
        let expected_gc_epoch = initial.gc_epoch;
        let binding_clone = b.clone();
        let expiring_ids = expired.clone();
        let lease_key = lease_id.clone();
        self.change(move |v, retry| {
            if retry && v.leases.contains_key(&lease_key) {
                return Ok(());
            }
            ensure!(
                v.root.sweeping == expected_sweep && v.root.gc_epoch == expected_gc_epoch,
                EngineError::new("GC owner changed")
            );
            ensure!(
                !v.intents
                    .keys()
                    .any(|id| v.leases.get(id).is_some_and(|l| l.binding == binding_clone)),
                EngineError::new("cannot expire snapshots while an intent is pending")
            );
            ensure!(
                !v.leases.values().any(|l| {
                    l.binding.table_uuid == binding_clone.table_uuid
                        && l.retired.is_none()
                        && l.reader
                            .or(l.input_snapshot)
                            .is_some_and(|n| expiring_ids.contains(&n))
                }),
                EngineError::new("snapshot pinned during expiration selection")
            );
            v.leases.insert(
                lease_key.clone(),
                Lease {
                    staged_at_ms: 0,
                    protection_deadline_ms: 0,
                    expiring: expiring_ids.clone(),
                    gc_epoch: v.root.gc_epoch,
                    binding: binding_clone.clone(),
                    input_snapshot: None,
                    reader: None,
                    retired: None,
                    data_prefix: format!("expire/{lease_key}"),
                    metadata_prefix: format!("expire/{lease_key}"),
                    pending: None,
                },
            );
            Ok(())
        })?;

        let submit_result = cat.submit(&request);
        drop(open);

        match submit_result {
            Ok(()) => {
                let clear_key = lease_id;
                let expected_sweep = initial.sweeping.clone();
                self.change(move |v, retry| {
                    if retry && !v.leases.contains_key(&clear_key) {
                        return Ok(());
                    }
                    ensure!(
                        v.root.sweeping == expected_sweep,
                        EngineError::new("lost sweep ownership")
                    );
                    v.leases.remove(&clear_key);
                    Ok(())
                })?;
                Ok(expired)
            }
            Err(err)
                if postberg_iceberg::find_error::<postberg_iceberg::CatalogRejection>(&err)
                    .is_some()
                    || matches!(
                        postberg_iceberg::find_error::<postberg_iceberg::CatalogError>(&err),
                        Some(postberg_iceberg::CatalogError::OwnershipConflict { .. })
                    ) =>
            {
                // Definitive catalog rejection: the expiration did not apply, so
                // release the pending expiration lease cleanly.
                let clear_key = lease_id;
                let _ = self.change(move |v, _| {
                    v.leases.remove(&clear_key);
                    Ok(())
                });
                Err(from_exn(err))
            }
            Err(err) => {
                // Ambiguous outcome (timeout/transport error): mark uncertain so
                // drain() refuses to claim clean shutdown and keep lease.expiring
                // + root.sweeping persisted until explicitly drained.
                self.uncertain
                    .store(true, std::sync::atomic::Ordering::Release);
                Err(from_exn(err))
            }
        }
    }

    /// Delete positively identified retired historical `*.metadata.json` files
    /// under `{table}/metadata/` that belong to this table UUID and are strictly
    /// older than the active metadata version and outside `metadata-log`.
    pub fn sweep_metadata(
        &self,
        b: &Binding,
        cat: &dyn IcebergCatalog,
        policy: Retention,
    ) -> Result<usize> {
        policy.authorize_sweep().map_err(from_exn)?;
        if let Some(configured) = cat.retention() {
            configured.authorize_sweep().map_err(from_exn)?;
        }
        let initial = self.epoch(true)?;
        let deleted =
            self.sweep_metadata_fenced(&initial, b, cat, policy, SWEEP_INVENTORY_LIMIT)?;
        self.release_sweep_fence(&initial, false)?;
        Ok(deleted)
    }

    fn sweep_metadata_fenced(
        &self,
        initial: &CheckpointRoot,
        b: &Binding,
        cat: &dyn IcebergCatalog,
        _policy: Retention,
        inventory_budget: usize,
    ) -> Result<usize> {
        let store = cat.store();
        let (meta, active_location) = cat.metadata_with_location().map_err(from_exn)?;
        if meta.is_null() {
            return Ok(0);
        }
        postberg_iceberg::validate_descriptor(&meta).map_err(from_exn)?;
        ensure!(
            meta["table-uuid"] == b.table_uuid,
            EngineError::new("wrong catalog UUID")
        );
        // Fail closed if the catalog does not expose an authoritative active metadata
        // pointer owned by this table store.
        let Some(active_location) = active_location else {
            return Ok(0);
        };
        if !owned_path(store.root(), &active_location) {
            return Ok(0);
        }
        let prefix = format!("{}/metadata/", store.root());
        let Some(active_name) = active_location.strip_prefix(&prefix) else {
            return Ok(0);
        };
        // Only sweep when the catalog uses a recognized monotonic Iceberg versioned
        // metadata filename scheme; fail closed otherwise so unrelated files or
        // in-flight concurrent uploads can never be deleted.
        let Some((active_scheme, active_ver)) = parse_versioned_metadata_name(active_name) else {
            return Ok(0);
        };

        let mut budget = SweepBudget::new(inventory_budget);
        let mut retained = BTreeSet::new();
        let record_retained = |meta: &Value,
                               active: &str,
                               retained: &mut BTreeSet<String>,
                               budget: &mut SweepBudget|
         -> Result<()> {
            insert_live(retained, active.to_owned(), budget)?;
            if let Some(log) = meta["metadata-log"].as_array() {
                for entry in log {
                    if let Some(file) = entry["metadata-file"].as_str() {
                        insert_live(retained, file.to_owned(), budget)?;
                    }
                }
            }
            Ok(())
        };
        record_retained(&meta, &active_location, &mut retained, &mut budget)?;

        // Positively confirm the active metadata URI is readable from this exact
        // store namespace and belongs to this table before enumerating candidates.
        let Ok(active_bytes) =
            store.get_bounded(&active_location, postberg_iceberg::METADATA_LIMIT)
        else {
            return Ok(0);
        };
        let Ok(active_doc) = serde_json::from_slice::<Value>(&active_bytes) else {
            return Ok(0);
        };
        if active_doc["table-uuid"].as_str() != Some(b.table_uuid.as_str()) {
            return Ok(0);
        }

        // Stream-delete strictly older retired versions in bounded batches.
        let mut batch: Vec<String> = Vec::with_capacity(PRUNE_BATCH_LIMIT);
        let mut deleted = 0usize;

        let flush_batch = |batch: &mut Vec<String>,
                           retained: &mut BTreeSet<String>,
                           budget: &mut SweepBudget,
                           deleted: &mut usize|
         -> Result<()> {
            if batch.is_empty() {
                return Ok(());
            }
            let _writer = self.writer.lock().unwrap();
            let fresh = View::read(&*self.store)?
                .ok_or_raise(|| EngineError::new("lost checkpoint during metadata sweep"))?;
            ensure!(
                fresh.root.sweeping == initial.sweeping
                    && fresh.root.writer_instance_id == initial.writer_instance_id
                    && fresh.root.gc_epoch == initial.gc_epoch,
                EngineError::new("GC owner changed")
            );
            let (latest, latest_location) = cat.metadata_with_location().map_err(from_exn)?;
            ensure!(
                !latest.is_null() && latest["table-uuid"] == b.table_uuid,
                EngineError::new("destination changed")
            );
            let Some(latest_location) = latest_location else {
                batch.clear();
                return Ok(());
            };
            if !owned_path(store.root(), &latest_location) {
                batch.clear();
                return Ok(());
            }
            let latest_seq = latest["last-sequence-number"]
                .as_u64()
                .ok_or_raise(|| EngineError::new("missing latest sequence"))?;
            let latest_updated = latest["last-updated-ms"]
                .as_u64()
                .ok_or_raise(|| EngineError::new("missing latest timestamp"))?;
            record_retained(&latest, &latest_location, retained, budget)?;

            for path in batch.drain(..) {
                if retained.contains(&path) {
                    continue;
                }
                // Positively prove this file is a retired metadata document of THIS exact
                // table before deleting it. Skip unreadable, missing, foreign, or newer files.
                let Ok(bytes) = store.get_bounded(&path, postberg_iceberg::METADATA_LIMIT) else {
                    continue;
                };
                let Ok(cand_meta) = serde_json::from_slice::<Value>(&bytes) else {
                    continue;
                };
                let is_retired_self = cand_meta["table-uuid"].as_str()
                    == Some(b.table_uuid.as_str())
                    && cand_meta["last-sequence-number"]
                        .as_u64()
                        .is_some_and(|seq| seq <= latest_seq)
                    && cand_meta["last-updated-ms"]
                        .as_u64()
                        .is_some_and(|ts| ts <= latest_updated);
                if is_retired_self {
                    store.delete(&path).map_err(from_exn)?;
                    *deleted += 1;
                }
            }
            Ok(())
        };

        // Charge once for the bounded reusable batch buffer.
        budget.charge(PRUNE_BATCH_LIMIT.saturating_mul(256))?;
        store
            .for_each_prefix(&prefix, &mut |path| {
                let name = path.strip_prefix(&prefix).ok_or_raise(|| {
                    postberg_iceberg::IcebergError::new("listing escaped prefix")
                })?;
                ensure!(
                    owned_path(store.root(), &path),
                    postberg_iceberg::IcebergError::new("unsafe deletion path")
                );
                if !name.contains('/')
                    && !retained.contains(&path)
                    && let Some((scheme, ver)) = parse_versioned_metadata_name(name)
                    && scheme == active_scheme
                    && ver < active_ver
                {
                    if batch.len() >= PRUNE_BATCH_LIMIT {
                        flush_batch(&mut batch, &mut retained, &mut budget, &mut deleted)
                            .map_err(to_iceberg)?;
                    }
                    batch.push(path);
                }
                Ok(())
            })
            .map_err(from_exn)?;

        flush_batch(&mut batch, &mut retained, &mut budget, &mut deleted)?;
        Ok(deleted)
    }

    /// Run a complete single-table GC pass under a single durable GC fence:
    /// expire old snapshots, sweep unreferenced Postberg data/delete/manifest
    /// objects, and sweep positively identified retired `*.metadata.json` files.
    pub fn gc_table(
        &self,
        b: &Binding,
        cat: &dyn IcebergCatalog,
        policy: Retention,
    ) -> Result<GcReport> {
        policy.authorize_sweep().map_err(from_exn)?;
        if let Some(configured) = cat.retention() {
            configured.authorize_sweep().map_err(from_exn)?;
        }
        let initial = self.epoch(true)?;
        let expired_snapshots = self.expire_snapshots_fenced(&initial, b, cat, policy)?;
        let deleted_objects =
            self.collect(&initial, b, cat, SWEEP_INVENTORY_LIMIT, &mut |_| Ok(()))?;
        let deleted_metadata_files =
            self.sweep_metadata_fenced(&initial, b, cat, policy, SWEEP_INVENTORY_LIMIT)?;
        self.release_sweep_fence(&initial, true)?;
        Ok(GcReport {
            expired_snapshots,
            deleted_objects,
            deleted_metadata_files,
        })
    }

    /// Run a non-blocking, lease-aware online GC pass suitable for periodic execution
    /// inside `postberg run`:
    ///
    /// 1. Acquires a durable GC fence (`gc_epoch += 1`, `sweeping = Some(token)`).
    /// 2. Best-effort expires unreferenced old snapshots; definitive concurrent conflicts
    ///    (in-flight publication intent, newly pinned snapshot, or catalog CAS rejection from a
    ///    concurrent flush) defer expiration cleanly to the next cycle without failing CDC or
    ///    leaving an active sweep fence behind.
    /// 3. Sweeps unreferenced Postberg data/Puffin/manifest objects and strictly older retired
    ///    `*.metadata.json` files while releasing `self.writer` before every physical
    ///    `store.delete` call so CDC publication never stalls on object deletes.
    /// 4. Honors `cancel` between deletes so graceful shutdown finishes synchronously and clears
    ///    `root.sweeping` with zero in-flight DELETE requests.
    pub fn gc_table_online(
        &self,
        b: &Binding,
        cat: &dyn IcebergCatalog,
        policy: Retention,
        cancel: &std::sync::atomic::AtomicBool,
    ) -> Result<GcReport> {
        use std::sync::atomic::Ordering;

        policy.authorize_sweep().map_err(from_exn)?;
        if let Some(configured) = cat.retention() {
            configured.authorize_sweep().map_err(from_exn)?;
        }
        if cancel.load(Ordering::Acquire) {
            return Ok(GcReport::default());
        }
        let initial = self.epoch(true)?;
        let mut expired_snapshots = Vec::new();
        if !cancel.load(Ordering::Acquire) {
            match self.expire_snapshots_fenced(&initial, b, cat, policy) {
                Ok(ids) => expired_snapshots = ids,
                Err(err)
                    if !self.uncertain.load(Ordering::Acquire)
                        && is_deferrable_online_expire_conflict(&err) => {}
                Err(err) => {
                    if !self.uncertain.load(Ordering::Acquire) {
                        let _ = self.release_sweep_fence(&initial, false);
                    }
                    return Err(err);
                }
            }
        }
        let uncertain_delete = std::sync::atomic::AtomicBool::new(false);
        let deleted_objects = if cancel.load(Ordering::Acquire) {
            Vec::new()
        } else {
            match self.collect_nonblocking(
                &initial,
                b,
                cat,
                SWEEP_INVENTORY_LIMIT,
                cancel,
                &uncertain_delete,
            ) {
                Ok(deleted) => deleted,
                Err(err) => {
                    if !self.uncertain.load(Ordering::Acquire)
                        && !uncertain_delete.load(Ordering::Acquire)
                    {
                        let _ = self.release_sweep_fence(&initial, false);
                    }
                    return Err(err);
                }
            }
        };
        let deleted_metadata_files = if cancel.load(Ordering::Acquire) {
            0
        } else {
            match self.sweep_metadata_nonblocking(
                &initial,
                b,
                cat,
                SWEEP_INVENTORY_LIMIT,
                cancel,
                &uncertain_delete,
            ) {
                Ok(deleted) => deleted,
                Err(err) => {
                    if !self.uncertain.load(Ordering::Acquire)
                        && !uncertain_delete.load(Ordering::Acquire)
                    {
                        let _ = self.release_sweep_fence(&initial, false);
                    }
                    return Err(err);
                }
            }
        };
        self.release_sweep_fence(&initial, true)?;
        Ok(GcReport {
            expired_snapshots,
            deleted_objects,
            deleted_metadata_files,
        })
    }

    fn collect_nonblocking(
        &self,
        initial: &CheckpointRoot,
        b: &Binding,
        cat: &dyn IcebergCatalog,
        inventory_budget: usize,
        cancel: &std::sync::atomic::AtomicBool,
        uncertain_delete: &std::sync::atomic::AtomicBool,
    ) -> Result<Vec<String>> {
        use std::sync::atomic::Ordering;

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
        let meta = cat.metadata().map_err(from_exn)?;
        if meta.is_null() {
            return Ok(vec![]);
        }
        ensure!(
            meta["table-uuid"] == b.table_uuid,
            EngineError::new("wrong catalog UUID")
        );
        let store = cat.store();
        marks.catalog(&*store, &meta, &mut budget)?;
        let mut candidates = vec![];
        let mut allocation_cache: BTreeMap<String, bool> = BTreeMap::new();
        for (folder, extensions) in [
            ("data", &["parquet", "puffin"][..]),
            ("metadata", &["avro"][..]),
        ] {
            if cancel.load(Ordering::Acquire) {
                return Ok(vec![]);
            }
            let prefix = format!("{}/{folder}/postberg/", store.root());
            store
                .for_each_prefix(&prefix, &mut |path| {
                    if cancel.load(Ordering::Acquire) {
                        return Ok(());
                    }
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
                        && !marks.exact.contains(&path)
                        && !marks.prefixes.iter().any(|p| path.starts_with(p))
                    {
                        let owned = if let Some(&cached) = allocation_cache.get(token) {
                            cached
                        } else {
                            let is_owned = self
                                .store
                                .get_with_etag(&self.allocation_path(token), 128)?
                                .is_some_and(|(owner, _)| {
                                    owner.as_ref() == b.table_uuid.as_bytes()
                                });
                            if allocation_cache.len() < ALLOCATION_CACHE_LIMIT {
                                allocation_cache.insert(token.to_owned(), is_owned);
                            }
                            is_owned
                        };
                        if owned {
                            budget
                                .charge(path.len().saturating_add(size_of::<String>()))
                                .map_err(to_iceberg)?;
                            candidates.push(path);
                        }
                    }
                    Ok(())
                })
                .map_err(from_exn)?;
        }
        if candidates.is_empty() || cancel.load(Ordering::Acquire) {
            return Ok(vec![]);
        }

        // Briefly synchronize against `self.writer` to capture every lease and
        // committed snapshot up to this barrier, then release `self.writer` BEFORE
        // issuing physical S3 DELETE requests so concurrent CDC commits never stall.
        // Because every candidate carries a pre-barrier random UUID v4 lease token
        // excluded from `fresh.leases` (retired leases stay retained while sweeping)
        // and from `latest` metadata, no future commit can ever reference `to_delete`.
        let to_delete: Vec<String> = {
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
            candidates
                .into_iter()
                .filter(|path| {
                    !marks.exact.contains(path)
                        && !marks.prefixes.iter().any(|p| path.starts_with(p))
                })
                .collect()
        };

        let mut deleted = Vec::with_capacity(to_delete.len());
        for path in to_delete {
            if cancel.load(Ordering::Acquire) {
                break;
            }
            if let Err(err) = store.delete(&path) {
                if is_uncertain_delete_error(&err) {
                    uncertain_delete.store(true, Ordering::Release);
                }
                return Err(from_exn(err));
            }
            deleted.push(path);
        }
        Ok(deleted)
    }

    fn sweep_metadata_nonblocking(
        &self,
        initial: &CheckpointRoot,
        b: &Binding,
        cat: &dyn IcebergCatalog,
        inventory_budget: usize,
        cancel: &std::sync::atomic::AtomicBool,
        uncertain_delete: &std::sync::atomic::AtomicBool,
    ) -> Result<usize> {
        use std::sync::atomic::Ordering;

        let store = cat.store();
        let (meta, active_location) = cat.metadata_with_location().map_err(from_exn)?;
        if meta.is_null() {
            return Ok(0);
        }
        postberg_iceberg::validate_descriptor(&meta).map_err(from_exn)?;
        ensure!(
            meta["table-uuid"] == b.table_uuid,
            EngineError::new("wrong catalog UUID")
        );
        let Some(active_location) = active_location else {
            return Ok(0);
        };
        if !owned_path(store.root(), &active_location) {
            return Ok(0);
        }
        let prefix = format!("{}/metadata/", store.root());
        let Some(active_name) = active_location.strip_prefix(&prefix) else {
            return Ok(0);
        };
        let Some((active_scheme, active_ver)) = parse_versioned_metadata_name(active_name) else {
            return Ok(0);
        };

        let mut budget = SweepBudget::new(inventory_budget);
        let mut retained = BTreeSet::new();
        let record_retained = |meta: &Value,
                               active: &str,
                               retained: &mut BTreeSet<String>,
                               budget: &mut SweepBudget|
         -> Result<()> {
            insert_live(retained, active.to_owned(), budget)?;
            if let Some(log) = meta["metadata-log"].as_array() {
                for entry in log {
                    if let Some(file) = entry["metadata-file"].as_str() {
                        insert_live(retained, file.to_owned(), budget)?;
                    }
                }
            }
            Ok(())
        };
        record_retained(&meta, &active_location, &mut retained, &mut budget)?;
        let Ok(active_bytes) =
            store.get_bounded(&active_location, postberg_iceberg::METADATA_LIMIT)
        else {
            return Ok(0);
        };
        let Ok(active_doc) = serde_json::from_slice::<Value>(&active_bytes) else {
            return Ok(0);
        };
        if active_doc["table-uuid"].as_str() != Some(b.table_uuid.as_str()) {
            return Ok(0);
        }

        let mut batch: Vec<String> = Vec::with_capacity(PRUNE_BATCH_LIMIT);
        let mut deleted = 0usize;
        let flush_batch = |batch: &mut Vec<String>,
                           retained: &mut BTreeSet<String>,
                           budget: &mut SweepBudget,
                           deleted: &mut usize|
         -> Result<()> {
            if batch.is_empty() || cancel.load(Ordering::Acquire) {
                batch.clear();
                return Ok(());
            }
            let (latest_seq, latest_updated) = {
                let _writer = self.writer.lock().unwrap();
                let fresh = View::read(&*self.store)?
                    .ok_or_raise(|| EngineError::new("lost checkpoint during metadata sweep"))?;
                ensure!(
                    fresh.root.sweeping == initial.sweeping
                        && fresh.root.writer_instance_id == initial.writer_instance_id
                        && fresh.root.gc_epoch == initial.gc_epoch,
                    EngineError::new("GC owner changed")
                );
                let (latest, latest_location) = cat.metadata_with_location().map_err(from_exn)?;
                ensure!(
                    !latest.is_null() && latest["table-uuid"] == b.table_uuid,
                    EngineError::new("destination changed")
                );
                let Some(latest_location) = latest_location else {
                    batch.clear();
                    return Ok(());
                };
                if !owned_path(store.root(), &latest_location) {
                    batch.clear();
                    return Ok(());
                }
                let latest_seq = latest["last-sequence-number"]
                    .as_u64()
                    .ok_or_raise(|| EngineError::new("missing latest sequence"))?;
                let latest_updated = latest["last-updated-ms"]
                    .as_u64()
                    .ok_or_raise(|| EngineError::new("missing latest timestamp"))?;
                record_retained(&latest, &latest_location, retained, budget)?;
                (latest_seq, latest_updated)
            };

            // Release `self.writer` before verifying and deleting strictly older retired files.
            for path in batch.drain(..) {
                if cancel.load(Ordering::Acquire) {
                    break;
                }
                if retained.contains(&path) {
                    continue;
                }
                let Ok(bytes) = store.get_bounded(&path, postberg_iceberg::METADATA_LIMIT) else {
                    continue;
                };
                let Ok(cand_meta) = serde_json::from_slice::<Value>(&bytes) else {
                    continue;
                };
                let is_retired_self = cand_meta["table-uuid"].as_str()
                    == Some(b.table_uuid.as_str())
                    && cand_meta["last-sequence-number"]
                        .as_u64()
                        .is_some_and(|seq| seq <= latest_seq)
                    && cand_meta["last-updated-ms"]
                        .as_u64()
                        .is_some_and(|ts| ts <= latest_updated);
                if is_retired_self {
                    if let Err(err) = store.delete(&path) {
                        if is_uncertain_delete_error(&err) {
                            uncertain_delete.store(true, Ordering::Release);
                        }
                        return Err(from_exn(err));
                    }
                    *deleted += 1;
                }
            }
            Ok(())
        };

        budget.charge(PRUNE_BATCH_LIMIT.saturating_mul(256))?;
        store
            .for_each_prefix(&prefix, &mut |path| {
                if cancel.load(Ordering::Acquire) {
                    return Ok(());
                }
                let name = path.strip_prefix(&prefix).ok_or_raise(|| {
                    postberg_iceberg::IcebergError::new("listing escaped prefix")
                })?;
                ensure!(
                    owned_path(store.root(), &path),
                    postberg_iceberg::IcebergError::new("unsafe deletion path")
                );
                if !name.contains('/')
                    && !retained.contains(&path)
                    && let Some((scheme, ver)) = parse_versioned_metadata_name(name)
                    && scheme == active_scheme
                    && ver < active_ver
                {
                    if batch.len() >= PRUNE_BATCH_LIMIT {
                        flush_batch(&mut batch, &mut retained, &mut budget, &mut deleted)
                            .map_err(to_iceberg)?;
                    }
                    batch.push(path);
                }
                Ok(())
            })
            .map_err(from_exn)?;
        flush_batch(&mut batch, &mut retained, &mut budget, &mut deleted)?;
        Ok(deleted)
    }

    /// Collect all 36-character UUID allocation tokens still present under a
    /// table's `{data,metadata}/postberg/` staging namespaces, charging memory
    /// against `budget`.
    fn collect_postberg_tokens_into(
        &self,
        cat: &dyn IcebergCatalog,
        live: &mut BTreeSet<String>,
        budget: &mut SweepBudget,
    ) -> Result<()> {
        let store = cat.store();
        for folder in ["data", "metadata"] {
            let prefix = format!("{}/{folder}/postberg/", store.root());
            store
                .for_each_prefix(&prefix, &mut |path| {
                    if let Some(name) = path.strip_prefix(&prefix)
                        && !name.contains('/')
                        && let Some(token) = name.get(..36)
                        && name.as_bytes().get(36) == Some(&b'-')
                        && Uuid::parse_str(token).is_ok()
                    {
                        let alloc_path = self.allocation_path(token);
                        insert_live(live, alloc_path, budget).map_err(to_iceberg)?;
                    }
                    Ok(())
                })
                .map_err(from_exn)?;
        }
        Ok(())
    }

    /// Reclaim superseded checkpoint store objects (`tables/`, `leases/`,
    /// `intents/`, `dict/`, `cancellations/`, `anchor/`, `slot/`, `attributes/`,
    /// and — when `catalogs` covers every registered table — orphaned
    /// `allocations/`) under a durable sweep fence that blocks concurrent
    /// writer handoff, while preserving commit proofs (`intents/<id>.json` and
    /// their dictionary/cancellation/anchor chains) for every retained snapshot
    /// in each catalog.
    pub fn prune_checkpoint_store(
        &self,
        catalogs: &[(&Binding, &dyn IcebergCatalog)],
    ) -> Result<usize> {
        self.prune_checkpoint_store_with_budget(catalogs, SWEEP_INVENTORY_LIMIT, |_| Ok(()))
    }

    /// Budgeted variant of [`Checkpoint::prune_checkpoint_store`] with an
    /// optional step observer for deterministic concurrency testing.
    pub fn prune_checkpoint_store_with_budget(
        &self,
        catalogs: &[(&Binding, &dyn IcebergCatalog)],
        inventory_budget: usize,
        mut on_before_list: impl FnMut(&CheckpointRoot) -> Result<()>,
    ) -> Result<usize> {
        let _prune = self.prune_guard.write().unwrap();
        // Acquire a durable sweep token BEFORE inspecting tables/allocations or
        // listing checkpoint prefixes so no replacement writer can silently take
        // over and install new manifests mid-prune.
        let initial = self.epoch(true)?;
        let (cached_empty_intents, cached_empty_leases, fresh) = {
            let _writer = self.writer.lock().unwrap();
            let (empty_intents, empty_leases) = {
                let v = self.view.lock().unwrap();
                (v.empty_intents, v.empty_leases)
            };
            let fresh = View::read(&*self.store)?
                .ok_or_raise(|| EngineError::new("lost checkpoint during prune"))?;
            ensure!(
                fresh.root.sweeping == initial.sweeping
                    && fresh.root.writer_epoch == initial.writer_epoch
                    && fresh.root.writer_instance_id == initial.writer_instance_id
                    && fresh.root.gc_epoch == initial.gc_epoch,
                EngineError::new("writer fenced")
            );
            (empty_intents, empty_leases, fresh)
        };

        let mut budget = SweepBudget::new(inventory_budget);
        let mut live = BTreeSet::new();
        insert_live(
            &mut live,
            format!("{}/root.json", self.store.root()),
            &mut budget,
        )?;
        insert_live(
            &mut live,
            format!("{}/creating-slot.json", self.store.root()),
            &mut budget,
        )?;
        collect_slot_paths(
            &*self.store,
            &fresh.root.slot_incarnation_sha256,
            &mut live,
            &mut budget,
        )?;
        collect_directory_paths::<TableCheckpoint>(
            &*self.store,
            "tables",
            &fresh.root.table_manifest_sha256,
            &mut live,
            &mut budget,
        )?;
        collect_directory_paths::<Lease>(
            &*self.store,
            "leases",
            &fresh.root.lease_manifest_sha256,
            &mut live,
            &mut budget,
        )?;
        collect_directory_paths::<Hash>(
            &*self.store,
            "intents",
            &fresh.root.intent_manifest_sha256,
            &mut live,
            &mut budget,
        )?;
        if let Some(h) = cached_empty_intents {
            insert_live(&mut live, path(&*self.store, "intents", &h), &mut budget)?;
        }
        if let Some(h) = cached_empty_leases {
            insert_live(&mut live, path(&*self.store, "leases", &h), &mut budget)?;
        }

        for table in fresh.tables.values() {
            collect_dict_chain(&*self.store, table.dictionary, &mut live, &mut budget)?;
            collect_cancellation_chain(
                &*self.store,
                table.cancellation_manifest,
                &mut live,
                &mut budget,
            )?;
            if let Some(anchor) = &table.external_anchor {
                insert_live(&mut live, path(&*self.store, "anchor", anchor), &mut budget)?;
            }
        }
        for (id, sha) in &fresh.intents {
            let intent_key = self.intent_path(id);
            insert_live(&mut live, intent_key.clone(), &mut budget)?;
            let mut decoded = Credits::default();
            let prepared: Prepared =
                checked(&*self.store, &intent_key, "prepared", sha, &mut decoded)?;
            collect_dict_chain(
                &*self.store,
                prepared.successor.dictionary,
                &mut live,
                &mut budget,
            )?;
            collect_cancellation_chain(
                &*self.store,
                prepared.successor.cancellation_manifest,
                &mut live,
                &mut budget,
            )?;
            if let Some(anchor) = &prepared.successor.external_anchor {
                insert_live(&mut live, path(&*self.store, "anchor", anchor), &mut budget)?;
            }
        }

        // Check under the prune barrier whether every registered table was
        // supplied so allocation tokens and retained-snapshot commit proofs
        // are collected atomically with respect to staging and publication.
        let mut seen_keys = BTreeSet::new();
        for (b, _) in catalogs {
            seen_keys.insert(b.key());
        }
        let all_tables_covered = seen_keys.len() == fresh.tables.len()
            && catalogs
                .iter()
                .all(|(b, _)| fresh.tables.get(&b.key()).is_some_and(|t| t.binding == **b));

        if all_tables_covered {
            for id in fresh.leases.keys().chain(fresh.intents.keys()) {
                insert_live(&mut live, self.allocation_path(id), &mut budget)?;
            }
            for (b, cat) in catalogs {
                let meta = cat.metadata().map_err(from_exn)?;
                if !meta.is_null() {
                    postberg_iceberg::validate_descriptor(&meta).map_err(from_exn)?;
                    ensure!(
                        meta["table-uuid"] == b.table_uuid,
                        EngineError::new("wrong catalog UUID during checkpoint prune")
                    );
                    // Retain completed intent JSONs and their dictionary / cancellation /
                    // anchor proofs for every snapshot still present in the catalog so
                    // `durable_own` / `verify_chain` remain intact for pinned chains.
                    if let Some(snapshots) = meta["snapshots"].as_array() {
                        for snap in snapshots {
                            if let Some(id) = snap["summary"]["postberg.intent_id"].as_str()
                                && Uuid::parse_str(id).is_ok()
                            {
                                let intent_key = self.intent_path(id);
                                insert_live(&mut live, intent_key.clone(), &mut budget)?;
                                if let Ok(bytes) = self
                                    .store
                                    .get_bounded(&intent_key, object_limit("prepared"))
                                    && let Ok(prepared) = serde_json::from_slice::<Prepared>(&bytes)
                                {
                                    collect_dict_chain(
                                        &*self.store,
                                        prepared.successor.dictionary,
                                        &mut live,
                                        &mut budget,
                                    )?;
                                    collect_cancellation_chain(
                                        &*self.store,
                                        prepared.successor.cancellation_manifest,
                                        &mut live,
                                        &mut budget,
                                    )?;
                                    if let Some(anchor) = &prepared.successor.external_anchor {
                                        insert_live(
                                            &mut live,
                                            path(&*self.store, "anchor", anchor),
                                            &mut budget,
                                        )?;
                                    }
                                }
                            }
                        }
                    }
                }
                self.collect_postberg_tokens_into(*cat, &mut live, &mut budget)?;
            }
        }

        // Verify the checkpoint version has not changed since we started collecting.
        {
            let _writer = self.writer.lock().unwrap();
            let check = View::read(&*self.store)?
                .ok_or_raise(|| EngineError::new("lost checkpoint during prune"))?;
            ensure!(
                check.root.sweeping == initial.sweeping
                    && check.root.checkpoint_version == initial.checkpoint_version
                    && check.root.gc_epoch == initial.gc_epoch,
                EngineError::new("checkpoint changed during prune census")
            );
        }

        on_before_list(&initial)?;

        let folders: &[&str] = if all_tables_covered {
            &[
                "tables",
                "leases",
                "intents",
                "dict",
                "cancellations",
                "anchor",
                "slot",
                "attributes",
                "allocations",
            ]
        } else {
            // Without full catalog coverage, never touch completed intent proofs,
            // dicts, cancellations, anchors, or allocations; prune only superseded
            // directory shards and slot/attribute pages.
            &["tables", "leases", "intents", "slot", "attributes"]
        };

        let mut deleted = 0usize;
        let mut batch: Vec<String> = Vec::with_capacity(PRUNE_BATCH_LIMIT);
        let flush_batch = |batch: &mut Vec<String>, deleted: &mut usize| -> Result<()> {
            if batch.is_empty() {
                return Ok(());
            }
            let _writer = self.writer.lock().unwrap();
            let check = View::read(&*self.store)?
                .ok_or_raise(|| EngineError::new("lost checkpoint during prune"))?;
            ensure!(
                check.root.sweeping == initial.sweeping
                    && check.root.writer_instance_id == initial.writer_instance_id
                    && check.root.gc_epoch == initial.gc_epoch
                    && check.root.checkpoint_version == initial.checkpoint_version,
                EngineError::new("GC owner changed")
            );
            for obj_path in batch.drain(..) {
                self.store.delete(&obj_path).map_err(from_exn)?;
                *deleted += 1;
            }
            Ok(())
        };

        for &folder in folders {
            let prefix = format!("{}/{folder}/", self.store.root());
            self.store
                .for_each_prefix(&prefix, &mut |obj_path| {
                    ensure!(
                        owned_path(self.store.root(), &obj_path),
                        postberg_iceberg::IcebergError::new("unsafe checkpoint deletion path")
                    );
                    if !all_tables_covered && folder == "intents" && obj_path.ends_with(".json") {
                        return Ok(());
                    }
                    if !live.contains(&obj_path) {
                        if batch.len() >= PRUNE_BATCH_LIMIT {
                            flush_batch(&mut batch, &mut deleted).map_err(to_iceberg)?;
                        }
                        if batch.is_empty() {
                            budget
                                .charge(obj_path.len().saturating_add(size_of::<String>()))
                                .map_err(to_iceberg)?;
                        }
                        batch.push(obj_path);
                    }
                    Ok(())
                })
                .map_err(from_exn)?;
            flush_batch(&mut batch, &mut deleted)?;
        }

        self.release_sweep_fence(&initial, false)?;
        Ok(deleted)
    }
}
