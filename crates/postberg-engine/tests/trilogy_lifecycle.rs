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

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use arrow_array::RecordBatch;
use bytes::Bytes;
use parquet::basic::LogicalType;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;
use parquet::schema::types::Type as ParquetType;
use postberg_engine::CompactionLimits;
use postberg_engine::Coordinator;
use postberg_engine::Crash;
use postberg_engine::checkpoint::Binding;
use postberg_engine::checkpoint::Checkpoint;
use postberg_engine::checkpoint::SlotIncarnation;
use postberg_engine::checkpoint::SourceRelationIncarnation;
use postberg_iceberg::AimdError;
use postberg_iceberg::ETag;
use postberg_iceberg::Exclusion;
use postberg_iceberg::IcebergCatalog;
use postberg_iceberg::IcebergError;
use postberg_iceberg::LocalFsCatalog;
use postberg_iceberg::LocalStore;
use postberg_iceberg::MemoryStore;
use postberg_iceberg::PermitPool;
use postberg_iceberg::RequestSemantics;
use postberg_iceberg::Retention;
use postberg_iceberg::S3CasCatalog;
use postberg_iceberg::State;
use postberg_iceberg::Store;
use postberg_iceberg::validate_managed_schema;
use postberg_index::InMemoryPkIndex;
use postberg_pg::Column;
use postberg_pg::ColumnDefault;
use postberg_pg::PgValue as V;
use postberg_pg::Relation;
use serde_json::Value;
use serde_json::json;

type TestResult<T = ()> = std::result::Result<T, exn::Exn>;

fn test_slot(table: &str) -> SlotIncarnation {
    SlotIncarnation {
        slot_name: "slot".into(),
        source_system_id: "sys".into(),
        database_oid: 7,
        creation_consistent_point_lsn: 1,
        created_at: 1,
        plugin: "pgoutput".into(),
        publication_name: "pub".into(),
        publication_epoch: 1,
        timeline_id: 1,
        timeline_divergence_lsn: None,
        tables: BTreeMap::from([(table.to_owned(), 1)]),
        attributes: BTreeMap::new(),
    }
}

fn test_binding(cat: &dyn IcebergCatalog) -> TestResult<Binding> {
    Ok(Binding {
        source_relation_incarnation: SourceRelationIncarnation {
            source_system_id: "sys".into(),
            database_oid: 7,
            table_oid: 1,
            topology_generation: 1,
        },
        membership_epoch: 1,
        destination_catalog_id: cat.store().root().to_owned(),
        table_uuid: cat.metadata()?["table-uuid"]
            .as_str()
            .unwrap_or_default()
            .to_owned(),
        target_ref: "main".into(),
        destination_generation: 1,
        activation_id: "initial".into(),
    })
}

fn overwrite_local_metadata(table_dir: &Path, meta: &Value) -> TestResult {
    let hint = fs::read_to_string(table_dir.join("metadata/version-hint.text"))?;
    let path = table_dir.join(format!("metadata/v{}.metadata.json", hint.trim()));
    fs::write(path, serde_json::to_vec(meta)?)?;
    Ok(())
}

fn basic_relation() -> Relation {
    Relation {
        id: 1,
        namespace: "public".into(),
        name: "items".into(),
        identity: b'd',
        columns: vec![
            Column {
                id: 1,
                name: "id".into(),
                oid: 23,
                typmod: -1,
                key: true,
                attnum: 1,
                initial_default: None,
            },
            Column {
                id: 2,
                name: "val".into(),
                oid: 25,
                typmod: -1,
                key: false,
                attnum: 2,
                initial_default: None,
            },
        ],
        attnum_field_ids: BTreeMap::from([(1, 1), (2, 2)]),
        relfilenode: Some(100),
        pk_attnums: vec![1],
    }
}

#[test]
fn retain_history_preserves_default_window_without_cliff_and_clamps_smoothly_under_headroom()
-> TestResult {
    // Case A: 132 snapshots under default Postberg retention (min_snapshots_to_keep = 128,
    // max_snapshot_age_ms = 15 min). Backdate the oldest 4 beyond 15 minutes and pad them
    // past 4 MiB. The next flush expires ONLY those 4 aged snapshots outside the 128-snapshot
    // window while preserving all 128 recent snapshots intact (zero cliff to 1!).
    let dir = tempfile::tempdir()?;
    let table_dir = dir.path().join("table_a");
    let cat = Arc::new(
        LocalFsCatalog::new(&table_dir)?.governed(Some(Retention::postberg(
            Exclusion::InceptionExclusion,
            false,
        ))),
    );
    let mut c = Coordinator::open(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(basic_relation()),
        "slot",
        3,
    )?;
    for i in 1..=4i32 {
        c.insert(vec![V::I32(i), V::Text(format!("v{i}"))])?;
        c.flush(i as u64 * 10, Crash::None)?;
    }
    let mut meta = cat.metadata()?;
    let template = meta["snapshots"].as_array().unwrap()[3].clone();
    let base_ts = template["timestamp-ms"].as_u64().unwrap();
    let head_id = meta["current-snapshot-id"].as_u64().unwrap();
    let head_seq = meta["last-sequence-number"].as_u64().unwrap();
    // Prepend 128 synthetic historical owned snapshots (ids 10_001..=10_128, seqs 1..=128)
    // and shift the 4 real snapshots to seqs 129..=132 so the table has 132 total snapshots.
    let mut all_snaps = Vec::with_capacity(132);
    let mut aged_ids = Vec::new();
    let mut fresh_kept_ids = Vec::new();
    for idx in 0..128u64 {
        let mut s = template.clone();
        let sid = 10_001 + idx;
        s["snapshot-id"] = json!(sid);
        s["sequence-number"] = json!(idx + 1);
        if idx == 0 {
            s.as_object_mut().unwrap().remove("parent-snapshot-id");
        } else {
            s["parent-snapshot-id"] = json!(10_000 + idx);
        }
        if idx < 4 {
            s["timestamp-ms"] = json!(base_ts.saturating_sub(30 * 60 * 1000));
            s["summary"]["padding"] = json!("p".repeat(1_200_000));
            aged_ids.push(sid);
        } else {
            s["timestamp-ms"] = json!(base_ts.saturating_sub(1_000));
            fresh_kept_ids.push(sid);
        }
        all_snaps.push(s);
    }
    let orig = meta["snapshots"].as_array().unwrap().clone();
    for (offset, mut s) in orig.into_iter().enumerate() {
        let sid = s["snapshot-id"].as_u64().unwrap();
        s["sequence-number"] = json!(129 + offset as u64);
        if offset == 0 {
            s["parent-snapshot-id"] = json!(10_128u64);
        }
        s["timestamp-ms"] = json!(base_ts);
        fresh_kept_ids.push(sid);
        all_snaps.push(s);
    }
    meta["snapshots"] = Value::Array(all_snaps);
    meta["last-sequence-number"] = json!(128 + head_seq);
    meta["current-snapshot-id"] = json!(head_id);
    overwrite_local_metadata(&table_dir, &meta)?;
    drop(c);

    let mut c = Coordinator::open(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        None,
        "slot",
        3,
    )?;
    c.insert(vec![V::I32(11), V::Text("v11".into())])?;
    c.flush(110, Crash::None)?;
    let remaining: Vec<u64> = cat.metadata()?["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["snapshot-id"].as_u64().unwrap())
        .collect();
    for id in &aged_ids {
        assert!(
            !remaining.contains(id),
            "aged snapshot {id} outside 128-snap / 15-min default window should have been expired"
        );
    }
    for id in &fresh_kept_ids {
        assert!(
            remaining.contains(id),
            "recent snapshot {id} inside 128-snap default window must survive without cliff"
        );
    }
    assert_eq!(remaining.len(), 129);

    // Case B: Oversized fresh burst (6 fresh snapshots x 1 MiB = 6 MiB > 4 MiB trigger).
    // Dynamic headroom clamp trims ONLY the oldest snapshots needed to return <= 4 MiB,
    // never collapsing to 1 snapshot.
    let dir_b = tempfile::tempdir()?;
    let table_dir_b = dir_b.path().join("table_b");
    let cat_b = Arc::new(
        LocalFsCatalog::new(&table_dir_b)?.governed(Some(Retention::postberg(
            Exclusion::InceptionExclusion,
            false,
        ))),
    );
    let mut c_b = Coordinator::open(
        cat_b.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(basic_relation()),
        "slot",
        3,
    )?;
    for i in 1..=6i32 {
        c_b.insert(vec![V::I32(i), V::Text(format!("b{i}"))])?;
        c_b.flush(i as u64 * 10, Crash::None)?;
    }
    let mut meta_b = cat_b.metadata()?;
    let snaps_b = meta_b["snapshots"].as_array_mut().unwrap();
    let oldest_b = snaps_b[0]["snapshot-id"].as_u64().unwrap();
    let newest_two_b: Vec<u64> = snaps_b[4..]
        .iter()
        .map(|s| s["snapshot-id"].as_u64().unwrap())
        .collect();
    for s in snaps_b.iter_mut() {
        s["summary"]["padding"] = json!("b".repeat(1 << 20));
    }
    overwrite_local_metadata(&table_dir_b, &meta_b)?;
    drop(c_b);

    let mut c_b = Coordinator::open(
        cat_b.clone(),
        Arc::new(InMemoryPkIndex::default()),
        None,
        "slot",
        3,
    )?;
    c_b.insert(vec![V::I32(7), V::Text("b7".into())])?;
    c_b.flush(70, Crash::None)?;
    let remaining_b: Vec<u64> = cat_b.metadata()?["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["snapshot-id"].as_u64().unwrap())
        .collect();
    assert!(
        !remaining_b.contains(&oldest_b),
        "oldest oversized snapshot must be clamped to stay under headroom"
    );
    assert!(
        remaining_b.len() >= 3,
        "dynamic clamp must preserve recent window rather than cliffing to 1, remaining={}",
        remaining_b.len()
    );
    for id in newest_two_b {
        assert!(remaining_b.contains(&id));
    }

    // Case C: Explicit operator retention floor (dynamic_headroom_clamp = false) fails closed
    // rather than silently violating `min_snapshots_to_keep`.
    let dir_c = tempfile::tempdir()?;
    let table_dir_c = dir_c.path().join("table_c");
    let cat_c = Arc::new(
        LocalFsCatalog::new(&table_dir_c)?.governed(Some(Retention::Postberg {
            exclusion: Exclusion::InceptionExclusion,
            list_delete_granted: false,
            min_snapshots_to_keep: Some(5),
            max_snapshot_age_ms: None,
            max_snapshot_age_hours: None,
        })),
    );
    let mut c_c = Coordinator::open(
        cat_c.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(basic_relation()),
        "slot",
        3,
    )?;
    for i in 1..=5i32 {
        c_c.insert(vec![V::I32(i), V::Text(format!("c{i}"))])?;
        c_c.flush(i as u64 * 10, Crash::None)?;
    }
    let mut meta_c = cat_c.metadata()?;
    for s in meta_c["snapshots"].as_array_mut().unwrap() {
        s["summary"]["padding"] = json!("c".repeat(2 << 20));
    }
    overwrite_local_metadata(&table_dir_c, &meta_c)?;
    drop(c_c);

    let mut c_c = Coordinator::open(
        cat_c.clone(),
        Arc::new(InMemoryPkIndex::default()),
        None,
        "slot",
        3,
    )?;
    c_c.insert(vec![V::I32(6), V::Text("c6".into())])?;
    let err = c_c.flush(60, Crash::None).unwrap_err();
    assert!(
        err.to_string().contains("exceeds safe recovery capacity"),
        "expected fail-closed capacity error for explicit retention floor, got: {err}"
    );
    Ok(())
}

struct BarrierDeleteStore {
    inner: Arc<dyn Store>,
    barrier: Option<Arc<Barrier>>,
    tripped: AtomicBool,
    deleted: Mutex<Vec<String>>,
}

impl Store for BarrierDeleteStore {
    fn root(&self) -> &str {
        self.inner.root()
    }
    fn get(&self, path: &str) -> postberg_iceberg::Result<Bytes> {
        self.inner.get(path)
    }
    fn get_with_etag(
        &self,
        path: &str,
        limit: usize,
    ) -> postberg_iceberg::Result<Option<(Bytes, ETag)>> {
        self.inner.get_with_etag(path, limit)
    }
    fn put(&self, path: &str, bytes: Vec<u8>) -> postberg_iceberg::Result<()> {
        self.inner.put(path, bytes)
    }
    fn put_if_none_match(&self, path: &str, bytes: Vec<u8>) -> postberg_iceberg::Result<ETag> {
        self.inner.put_if_none_match(path, bytes)
    }
    fn put_if_match(
        &self,
        path: &str,
        bytes: Vec<u8>,
        etag: &str,
    ) -> postberg_iceberg::Result<ETag> {
        self.inner.put_if_match(path, bytes, etag)
    }
    fn list_prefix(&self, prefix: &str) -> postberg_iceberg::Result<Vec<String>> {
        self.inner.list_prefix(prefix)
    }
    fn delete(&self, path: &str) -> postberg_iceberg::Result<()> {
        if let Some(barrier) = &self.barrier
            && !self.tripped.swap(true, Ordering::AcqRel)
        {
            barrier.wait();
            barrier.wait();
        }
        self.deleted.lock().unwrap().push(path.to_owned());
        self.inner.delete(path)
    }
    fn point(
        &self,
        path: &str,
        size: u64,
        pos: u32,
        ids: &[i32],
    ) -> postberg_iceberg::Result<RecordBatch> {
        self.inner.point(path, size, pos, ids)
    }
}

struct WrappedCatalog {
    inner: Arc<LocalFsCatalog>,
    store: Arc<BarrierDeleteStore>,
}

impl IcebergCatalog for WrappedCatalog {
    fn store(&self) -> Arc<dyn Store> {
        self.store.clone()
    }
    fn retention(&self) -> Option<Retention> {
        self.inner.retention()
    }
    fn is_exclusive_local(&self) -> bool {
        self.inner.is_exclusive_local()
    }
    fn metadata(&self) -> postberg_iceberg::Result<Value> {
        self.inner.metadata()
    }
    fn metadata_with_location(&self) -> postberg_iceberg::Result<(Value, Option<String>)> {
        self.inner.metadata_with_location()
    }
    fn prepare(&self, state: &State) -> postberg_iceberg::Result<()> {
        self.inner.prepare(state)
    }
    fn load(&self) -> postberg_iceberg::Result<Option<State>> {
        self.inner.load()
    }
    fn submit(&self, body: &Value) -> postberg_iceberg::Result<()> {
        self.inner.submit(body)
    }
}

#[test]
fn gc_table_online_sweeps_nonblocking_respects_leases_pins_and_cancellation() -> TestResult {
    let dir = tempfile::tempdir()?;
    let table_dir = dir.path().join("table");
    let spool = dir.path().join("spool");
    fs::create_dir_all(&spool)?;
    let policy = Retention::Postberg {
        exclusion: Exclusion::InceptionExclusion,
        list_delete_granted: true,
        min_snapshots_to_keep: Some(2),
        max_snapshot_age_ms: None,
        max_snapshot_age_hours: None,
    };
    let inner_cat = Arc::new(LocalFsCatalog::new(&table_dir)?.governed(Some(policy)));
    let barrier = Arc::new(Barrier::new(2));
    let spy_store = Arc::new(BarrierDeleteStore {
        inner: inner_cat.store(),
        barrier: Some(barrier.clone()),
        tripped: AtomicBool::new(false),
        deleted: Mutex::new(Vec::new()),
    });
    let cat = Arc::new(WrappedCatalog {
        inner: inner_cat.clone(),
        store: spy_store.clone(),
    });

    let cp =
        Checkpoint::acquire_after_drain(Arc::new(MemoryStore::default()), &test_slot("items"), 1)?;
    let mut c = Coordinator::open_managed(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(basic_relation()),
        "slot",
        3,
        cp.clone(),
        test_binding(cat.as_ref())?,
    )?;
    c.configure_spill(&spool, 4 << 20)?;
    c.configure_compaction(CompactionLimits {
        memory: 16 << 20,
        l0_trigger: 4,
        ..Default::default()
    })?;

    for i in 1..=6i32 {
        c.insert(vec![V::I32(i), V::Text(format!("row-{i}"))])?;
        c.flush(i as u64 * 10, Crash::None)?;
    }
    // Compact all 6 L0 files into 1 consolidated file so earlier Parquet files become
    // reclaimable once their snapshots expire.
    let plan = c.plan()?.execute()?;
    c.finish(plan, Crash::None)?;

    let binding = cp.table(&c.binding_id()).unwrap().binding;
    let snaps_before: Vec<u64> = cat.metadata()?["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["snapshot-id"].as_u64().unwrap())
        .collect();
    assert!(snaps_before.len() >= 7);
    let pinned_snap = snaps_before[2];
    let reader_lease = cp.reader(&binding, cat.as_ref(), pinned_snap)?;

    // Negative guard: list_delete_granted = false fails closed with zero deletions.
    let unauthorized = Retention::Postberg {
        exclusion: Exclusion::InceptionExclusion,
        list_delete_granted: false,
        min_snapshots_to_keep: Some(2),
        max_snapshot_age_ms: None,
        max_snapshot_age_hours: None,
    };
    let cancel = Arc::new(AtomicBool::new(false));
    assert!(
        cp.gc_table_online(&binding, cat.as_ref(), unauthorized, &cancel)
            .is_err()
    );
    assert!(spy_store.deleted.lock().unwrap().is_empty());

    // Launch online GC on a background thread; it parks inside `store.delete(...)` AFTER
    // releasing Checkpoint's writer lock.
    let cp_bg = cp.clone();
    let cat_bg = cat.clone();
    let binding_bg = binding.clone();
    let cancel_bg = cancel.clone();
    let gc_handle = std::thread::spawn(move || {
        cp_bg.gc_table_online(&binding_bg, cat_bg.as_ref(), policy, &cancel_bg)
    });

    // Wait until online GC enters physical object deletion.
    barrier.wait();

    // Concurrent CDC flush MUST succeed without blocking while online GC holds the sweep token!
    c.insert(vec![V::I32(99), V::Text("concurrent-cdc".into())])?;
    c.flush(990, Crash::None)?;

    // Release online GC to finish deleting unreferenced objects & retired metadata files.
    barrier.wait();
    let report = gc_handle.join().unwrap()?;
    assert!(
        !report.expired_snapshots.is_empty(),
        "online GC should expire old snapshots"
    );
    assert!(
        !report.deleted_objects.is_empty(),
        "online GC should delete unreferenced Parquet/manifest objects"
    );
    assert!(
        report.deleted_metadata_files > 0,
        "online GC should sweep retired v*.metadata.json files"
    );
    assert!(
        cp.root().sweeping.is_none(),
        "online GC must clear root.sweeping after completing"
    );

    // Pinned snapshot survived expiration; live table still reads every single row including
    // the concurrently flushed row 99.
    let snaps_after: Vec<u64> = cat.metadata()?["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["snapshot-id"].as_u64().unwrap())
        .collect();
    assert!(
        snaps_after.contains(&pinned_snap),
        "reader-pinned snapshot must never be expired"
    );
    drop(reader_lease);
    let live = c.live()?;
    assert_eq!(live.len(), 7);
    assert!(
        live.values()
            .any(|row| row[0] == V::I32(99) && row[1] == V::Text("concurrent-cdc".into()))
    );

    // Pre-cancelled online GC exits promptly with zero deletions and clean sweep state.
    let cancel_now = AtomicBool::new(true);
    let report_cancelled = cp.gc_table_online(&binding, cat.as_ref(), policy, &cancel_now)?;
    assert!(report_cancelled.deleted_objects.is_empty());
    assert!(cp.root().sweeping.is_none());
    Ok(())
}

#[test]
fn uuid_maps_to_iceberg_uuid_and_passes_s3_tables_and_s3_cas_validation() -> TestResult {
    for version in [2u8, 3u8] {
        let dir = tempfile::tempdir()?;
        let wh_dir = dir.path().join("wh");
        fs::create_dir_all(&wh_dir)?;
        let wh_canon = wh_dir.canonicalize()?;
        let warehouse = format!("file://{}", wh_canon.display());
        let cas = Arc::new(S3CasCatalog::from_stores(
            &warehouse,
            "public",
            "users",
            Arc::new(LocalStore::new(&wh_canon)?),
            |uri| {
                Ok(Arc::new(LocalStore::new(Path::new(
                    uri.strip_prefix("file://").unwrap(),
                ))?))
            },
        )?);
        let rel = Relation {
            id: 1,
            namespace: "public".into(),
            name: "users".into(),
            identity: b'd',
            columns: vec![
                Column {
                    id: 1,
                    name: "user_id".into(),
                    oid: 2950,
                    typmod: -1,
                    key: true,
                    attnum: 1,
                    initial_default: None,
                },
                Column {
                    id: 2,
                    name: "tenant_id".into(),
                    oid: 2950,
                    typmod: -1,
                    key: false,
                    attnum: 2,
                    initial_default: None,
                },
            ],
            attnum_field_ids: BTreeMap::from([(1, 1), (2, 2)]),
            relfilenode: Some(10),
            pk_attnums: vec![1],
        };
        let mut c = Coordinator::open(
            cas.clone(),
            Arc::new(InMemoryPkIndex::default()),
            Some(rel),
            "slot",
            version,
        )?;
        let u1 = *uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000")?.as_bytes();
        let u2 = *uuid::Uuid::parse_str("6ba7b810-9dad-11d1-80b4-00c04fd430c8")?.as_bytes();
        c.insert(vec![V::Uuid(u1), V::Uuid(u2)])?;
        c.insert(vec![V::Uuid(u2), V::Null])?;
        c.flush(10, Crash::None)?;

        let meta = cas.metadata()?;
        let fields = meta["schemas"][0]["fields"].as_array().unwrap();
        assert_eq!(fields[0]["type"], "uuid");
        assert_eq!(fields[1]["type"], "uuid");
        validate_managed_schema(&meta["schemas"][0])?;

        // Inspect Parquet physical schema to confirm LogicalType::Uuid is written.
        let data_file = c.state().files.values().next().unwrap();
        let bytes = cas.store().get(&data_file.path)?;
        let reader = SerializedFileReader::new(bytes)?;
        let pq_fields = reader.metadata().file_metadata().schema().get_fields();
        for f in pq_fields {
            assert_eq!(
                f.get_basic_info().logical_type_ref(),
                Some(&LogicalType::Uuid),
                "expected Parquet LogicalType::Uuid for {}",
                f.name()
            );
        }

        // Round-trip live scan and point lookup.
        let live = c.live()?;
        assert_eq!(live.len(), 2);
        let resolved = c
            .resolve_committed_row(&vec![V::Uuid(u1), V::Null])?
            .unwrap();
        assert_eq!(resolved, vec![V::Uuid(u1), V::Uuid(u2)]);
    }
    Ok(())
}

#[test]
fn json_and_jsonb_emit_iceberg_v3_variant_through_s3_cas_compaction_and_v2_string_compat()
-> TestResult {
    let json_rel = |version_tag: &str| Relation {
        id: 1,
        namespace: "public".into(),
        name: format!("docs_{version_tag}"),
        identity: b'd',
        columns: vec![
            Column {
                id: 1,
                name: "id".into(),
                oid: 23,
                typmod: -1,
                key: true,
                attnum: 1,
                initial_default: None,
            },
            Column {
                id: 2,
                name: "doc".into(),
                oid: 3802, // JSONB
                typmod: -1,
                key: false,
                attnum: 2,
                initial_default: None,
            },
            Column {
                id: 3,
                name: "raw".into(),
                oid: 114, // JSON
                typmod: -1,
                key: false,
                attnum: 3,
                initial_default: None,
            },
        ],
        attnum_field_ids: BTreeMap::from([(1, 1), (2, 2), (3, 3)]),
        relfilenode: Some(20),
        pk_attnums: vec![1],
    };

    // 1) Iceberg v3 via S3CasCatalog (validates full goose-iceberg-spec v3 "variant" contract!).
    let dir_v3 = tempfile::tempdir()?;
    let wh_v3_dir = dir_v3.path().join("wh");
    fs::create_dir_all(&wh_v3_dir)?;
    let wh_v3_canon = wh_v3_dir.canonicalize()?;
    let wh_v3 = format!("file://{}", wh_v3_canon.display());
    let spool_v3 = dir_v3.path().join("spool");
    fs::create_dir_all(&spool_v3)?;
    let cas_v3 = Arc::new(S3CasCatalog::from_stores(
        &wh_v3,
        "public",
        "docs_v3",
        Arc::new(LocalStore::new(&wh_v3_canon)?),
        |uri| {
            Ok(Arc::new(LocalStore::new(Path::new(
                uri.strip_prefix("file://").unwrap(),
            ))?))
        },
    )?);
    let mut c3 = Coordinator::open(
        cas_v3.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(json_rel("v3")),
        "slot",
        3,
    )?;
    c3.configure_spill(&spool_v3, 4 << 20)?;
    c3.configure_compaction(CompactionLimits {
        memory: 16 << 20,
        l0_trigger: 2,
        ..Default::default()
    })?;

    let long_str = "x".repeat(120);
    let complex_json = json!({
        "z": [true, false, null, -42, 0, 18446744073709551615u64],
        "a": {"nested": long_str, "empty": "", "unicode": "鹅db"},
        "pi": 3.5
    })
    .to_string();

    // Row 1: SQL NULL vs JSON null distinction.
    c3.insert(vec![V::I32(1), V::Null, V::Text("null".into())])?;
    // Row 2: complex nested JSONB with u64::MAX, long string, Unicode, arrays.
    c3.insert(vec![
        V::I32(2),
        V::Text(complex_json.clone()),
        V::Text("[]".into()),
    ])?;
    c3.flush(10, Crash::None)?;

    // Flush 2: TOAST Unchanged update on row 2 + new row 3.
    c3.update(
        vec![V::I32(2), V::Unchanged, V::Text(r#"{"updated":1}"#.into())],
        None,
        false,
    )?;
    c3.insert(vec![V::I32(3), V::Text("42".into()), V::Null])?;
    c3.flush(20, Crash::None)?;

    // Inspect Iceberg v3 schema metadata.
    let meta3 = cas_v3.metadata()?;
    let fields3 = meta3["schemas"][0]["fields"].as_array().unwrap();
    assert_eq!(fields3[1]["type"], "variant");
    assert_eq!(fields3[2]["type"], "variant");

    // Inspect written Parquet schema: both `doc` and `raw` must be Parquet Variant v1 structs
    // (`GROUP (VARIANT(1)) { REQUIRED BINARY metadata; REQUIRED BINARY value; }`).
    let first_file = c3.state().files.values().next().unwrap();
    let pq_bytes = cas_v3.store().get(&first_file.path)?;
    let pq_reader = SerializedFileReader::new(pq_bytes)?;
    let pq_fields = pq_reader.metadata().file_metadata().schema().get_fields();
    for idx in [1usize, 2] {
        let f = &pq_fields[idx];
        assert!(
            matches!(
                f.get_basic_info().logical_type_ref(),
                Some(LogicalType::Variant { .. })
            ),
            "expected Parquet LogicalType::Variant for {}, got {:?}",
            f.name(),
            f.get_basic_info().logical_type_ref()
        );
        match f.as_ref() {
            ParquetType::GroupType { fields, .. } => {
                let names: Vec<&str> = fields.iter().map(|c| c.name()).collect();
                assert_eq!(names, ["metadata", "value"]);
            }
            other => panic!("expected group type for variant, got {other:?}"),
        }
    }

    // Compact L0 files and verify cold reopen round-trips all variant rows cleanly!
    let compacted = c3.plan()?.execute()?;
    c3.finish(compacted, Crash::None)?;
    drop(c3);

    let reloaded = Coordinator::open(
        cas_v3.clone(),
        Arc::new(InMemoryPkIndex::default()),
        None,
        "slot",
        3,
    )?;
    let live = reloaded.live()?;
    assert_eq!(live.len(), 3);
    let by_id: BTreeMap<i32, Vec<V>> = live
        .into_values()
        .map(|row| {
            let V::I32(id) = row[0] else {
                panic!("expected i32 pk");
            };
            (id, row)
        })
        .collect();
    // Row 1: doc is SQL NULL, raw is JSON null!
    assert_eq!(by_id[&1][1], V::Null);
    assert_eq!(by_id[&1][2], V::Text("null".into()));
    // Row 2: TOAST-preserved complex doc + updated raw!
    let V::Text(doc2) = &by_id[&2][1] else {
        panic!("expected text json");
    };
    assert_eq!(
        serde_json::from_str::<Value>(doc2)?,
        serde_json::from_str::<Value>(&complex_json)?
    );
    let V::Text(raw2) = &by_id[&2][2] else {
        panic!("expected text json");
    };
    assert_eq!(serde_json::from_str::<Value>(raw2)?, json!({"updated": 1}));
    assert_eq!(by_id[&3][1], V::Text("42".into()));
    assert_eq!(by_id[&3][2], V::Null);

    // 2) Iceberg v2 stays `"string"` for JSON/JSONB.
    let dir_v2 = tempfile::tempdir()?;
    let cat_v2 = Arc::new(LocalFsCatalog::new(dir_v2.path().join("table_v2"))?);
    let mut c2 = Coordinator::open(
        cat_v2.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(json_rel("v2")),
        "slot",
        2,
    )?;
    c2.insert(vec![V::I32(1), V::Text(r#"{"v":2}"#.into()), V::Null])?;
    c2.flush(10, Crash::None)?;
    let meta2 = cat_v2.metadata()?;
    assert_eq!(meta2["schemas"][0]["fields"][1]["type"], "string");
    assert_eq!(meta2["schemas"][0]["fields"][2]["type"], "string");
    assert_eq!(c2.live()?.len(), 1);
    Ok(())
}

#[test]
fn jsonb_v3_variant_rejects_non_null_default_and_preserves_legacy_v3_string() -> TestResult {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path().join("table"))?);
    let mut rel = basic_relation();
    let mut c = Coordinator::open(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(rel.clone()),
        "slot",
        3,
    )?;
    c.insert(vec![V::I32(1), V::Text("a".into())])?;
    c.flush(10, Crash::None)?;

    // Adding a JSONB column with non-null default on Iceberg v3 must fail cleanly (Iceberg v3
    // forbids non-null defaults on variant columns).
    let mut bad_rel = rel.clone();
    bad_rel.columns.push(Column {
        id: 0,
        name: "meta".into(),
        oid: 3802,
        typmod: -1,
        key: false,
        attnum: 3,
        initial_default: Some(ColumnDefault(V::Text(r#"{"a":1}"#.into()))),
    });
    assert!(
        c.evolve(bad_rel).is_err(),
        "non-null default on Iceberg v3 variant column must be rejected"
    );

    // Adding a JSONB column with NULL default succeeds and emits `"variant"`.
    rel.columns.push(Column {
        id: 0,
        name: "meta".into(),
        oid: 3802,
        typmod: -1,
        key: false,
        attnum: 3,
        initial_default: None,
    });
    c.evolve(rel.clone())?;
    c.insert(vec![
        V::I32(2),
        V::Text("b".into()),
        V::Text(r#"{"k":2}"#.into()),
    ])?;
    c.flush(20, Crash::None)?;
    let fields = c.state().schema["fields"].as_array().unwrap();
    assert_eq!(fields[2]["type"], "variant");

    // Pre-existing legacy v3 table where a JSONB column was previously stored as `"string"`
    // must stay `"string"` across evolution (never promoting `"string"` -> `"variant"`).
    let dir_legacy = tempfile::tempdir()?;
    let table_legacy = dir_legacy.path().join("legacy");
    let cat_legacy = Arc::new(LocalFsCatalog::new(&table_legacy)?);
    let mut legacy_rel = Relation {
        id: 1,
        namespace: "public".into(),
        name: "legacy".into(),
        identity: b'd',
        columns: vec![
            Column {
                id: 1,
                name: "id".into(),
                oid: 23,
                typmod: -1,
                key: true,
                attnum: 1,
                initial_default: None,
            },
            Column {
                id: 2,
                name: "payload".into(),
                oid: 25,
                typmod: -1,
                key: false,
                attnum: 2,
                initial_default: None,
            },
        ],
        attnum_field_ids: BTreeMap::from([(1, 1), (2, 2)]),
        relfilenode: Some(30),
        pk_attnums: vec![1],
    };
    let mut c_legacy = Coordinator::open(
        cat_legacy.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(legacy_rel.clone()),
        "slot",
        3,
    )?;
    c_legacy.insert(vec![V::I32(1), V::Text(r#"{"old":true}"#.into())])?;
    c_legacy.flush(10, Crash::None)?;
    drop(c_legacy);
    // Simulate a legacy v3 table created before Postberg emitted `"variant"`:
    // the Iceberg schema has `"type": "string"` while `postberg.relation` records OID 3802.
    legacy_rel.columns[1].oid = 3802;
    let mut meta = cat_legacy.metadata()?;
    for snap in meta["snapshots"].as_array_mut().unwrap() {
        let summary = snap["summary"].as_object_mut().unwrap();
        summary.remove("postberg.state");
        summary.insert(
            "postberg.relation".into(),
            json!(serde_json::to_string(&legacy_rel)?),
        );
    }
    overwrite_local_metadata(&table_legacy, &meta)?;

    let mut c_legacy = Coordinator::open(
        cat_legacy.clone(),
        Arc::new(InMemoryPkIndex::default()),
        None,
        "slot",
        3,
    )?;
    legacy_rel.columns.push(Column {
        id: 0,
        name: "note".into(),
        oid: 25,
        typmod: -1,
        key: false,
        attnum: 3,
        initial_default: None,
    });
    c_legacy.evolve(legacy_rel)?;
    let legacy_fields = c_legacy.state().schema["fields"].as_array().unwrap();
    assert_eq!(
        legacy_fields[1]["type"], "string",
        "pre-existing legacy v3 JSONB column must remain string"
    );
    Ok(())
}

struct FaultingSweepStore {
    inner: Arc<dyn Store>,
    fail_next_list: AtomicBool,
    fail_next_delete_uncertain: AtomicBool,
}

impl Store for FaultingSweepStore {
    fn root(&self) -> &str {
        self.inner.root()
    }
    fn get(&self, path: &str) -> postberg_iceberg::Result<Bytes> {
        self.inner.get(path)
    }
    fn get_with_etag(
        &self,
        path: &str,
        limit: usize,
    ) -> postberg_iceberg::Result<Option<(Bytes, ETag)>> {
        self.inner.get_with_etag(path, limit)
    }
    fn put(&self, path: &str, bytes: Vec<u8>) -> postberg_iceberg::Result<()> {
        self.inner.put(path, bytes)
    }
    fn put_if_none_match(&self, path: &str, bytes: Vec<u8>) -> postberg_iceberg::Result<ETag> {
        self.inner.put_if_none_match(path, bytes)
    }
    fn put_if_match(
        &self,
        path: &str,
        bytes: Vec<u8>,
        etag: &str,
    ) -> postberg_iceberg::Result<ETag> {
        self.inner.put_if_match(path, bytes, etag)
    }
    fn list_prefix(&self, prefix: &str) -> postberg_iceberg::Result<Vec<String>> {
        if self.fail_next_list.swap(false, Ordering::AcqRel) {
            exn::bail!(IcebergError::new("transient S3 list_prefix failure"));
        }
        self.inner.list_prefix(prefix)
    }
    fn for_each_prefix(
        &self,
        prefix: &str,
        visit: &mut dyn FnMut(String) -> postberg_iceberg::Result<()>,
    ) -> postberg_iceberg::Result<()> {
        if self.fail_next_list.swap(false, Ordering::AcqRel) {
            exn::bail!(IcebergError::new("transient S3 list_prefix failure"));
        }
        self.inner.for_each_prefix(prefix, visit)
    }
    fn delete(&self, path: &str) -> postberg_iceberg::Result<()> {
        if self
            .fail_next_delete_uncertain
            .swap(false, Ordering::AcqRel)
        {
            return Err(exn::Exn::new(AimdError::DeadlineExceeded {
                pool: PermitPool::DataPut,
                semantics: RequestSemantics::Idempotent,
                detail: format!("injected timeout deleting {path}"),
            })
            .raise(IcebergError::new("uncertain delete timeout")));
        }
        self.inner.delete(path)
    }
    fn point(
        &self,
        path: &str,
        size: u64,
        pos: u32,
        ids: &[i32],
    ) -> postberg_iceberg::Result<RecordBatch> {
        self.inner.point(path, size, pos, ids)
    }
}

struct FaultingCatalog {
    inner: Arc<LocalFsCatalog>,
    store: Arc<FaultingSweepStore>,
}

impl IcebergCatalog for FaultingCatalog {
    fn store(&self) -> Arc<dyn Store> {
        self.store.clone()
    }
    fn retention(&self) -> Option<Retention> {
        self.inner.retention()
    }
    fn is_exclusive_local(&self) -> bool {
        self.inner.is_exclusive_local()
    }
    fn metadata(&self) -> postberg_iceberg::Result<Value> {
        self.inner.metadata()
    }
    fn metadata_with_location(&self) -> postberg_iceberg::Result<(Value, Option<String>)> {
        self.inner.metadata_with_location()
    }
    fn prepare(&self, state: &State) -> postberg_iceberg::Result<()> {
        self.inner.prepare(state)
    }
    fn load(&self) -> postberg_iceberg::Result<Option<State>> {
        self.inner.load()
    }
    fn submit(&self, body: &Value) -> postberg_iceberg::Result<()> {
        self.inner.submit(body)
    }
}

#[test]
fn gc_table_online_releases_sweep_fence_on_transient_list_error_and_pins_on_uncertain_delete()
-> TestResult {
    let dir = tempfile::tempdir()?;
    let table_dir = dir.path().join("table");
    let spool = dir.path().join("spool");
    fs::create_dir_all(&spool)?;
    let policy = Retention::Postberg {
        exclusion: Exclusion::InceptionExclusion,
        list_delete_granted: true,
        min_snapshots_to_keep: Some(2),
        max_snapshot_age_ms: None,
        max_snapshot_age_hours: None,
    };
    let inner_cat = Arc::new(LocalFsCatalog::new(&table_dir)?.governed(Some(policy)));
    let fault_store = Arc::new(FaultingSweepStore {
        inner: inner_cat.store(),
        fail_next_list: AtomicBool::new(false),
        fail_next_delete_uncertain: AtomicBool::new(false),
    });
    let cat = Arc::new(FaultingCatalog {
        inner: inner_cat.clone(),
        store: fault_store.clone(),
    });
    let protected = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(protected.clone(), &test_slot("items"), 1)?;
    let mut c = Coordinator::open_managed(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(basic_relation()),
        "slot",
        3,
        cp.clone(),
        test_binding(cat.as_ref())?,
    )?;
    c.configure_spill(&spool, 4 << 20)?;
    c.configure_compaction(CompactionLimits {
        memory: 16 << 20,
        l0_trigger: 4,
        ..Default::default()
    })?;
    for i in 1..=6i32 {
        c.insert(vec![V::I32(i), V::Text(format!("row-{i}"))])?;
        c.flush(i as u64 * 10, Crash::None)?;
    }
    let plan = c.plan()?.execute()?;
    c.finish(plan, Crash::None)?;

    let binding = cp.table(&c.binding_id()).unwrap().binding;
    let cancel = AtomicBool::new(false);

    // 1. Inject a transient list_prefix failure inside collect_nonblocking: gc_table_online must
    //    return Err, release root.sweeping so future GC isn't bricked, succeed on the very next
    //    pass, and still allow clean_shutdown = true on drain().
    fault_store.fail_next_list.store(true, Ordering::Release);
    assert!(
        cp.gc_table_online(&binding, cat.as_ref(), policy, &cancel)
            .is_err()
    );
    assert!(
        cp.root().sweeping.is_none(),
        "transient list_prefix error must release root.sweeping fence"
    );

    let report = cp.gc_table_online(&binding, cat.as_ref(), policy, &cancel)?;
    assert!(
        !report.deleted_objects.is_empty() || report.deleted_metadata_files > 0,
        "subsequent online GC pass after transient list error must succeed"
    );
    assert!(cp.root().sweeping.is_none());

    cp.drain()?;
    assert_eq!(
        Checkpoint::inspect_epoch(&*protected)?,
        Some((1, true)),
        "drain() must persist clean_shutdown = true after transient list_prefix recovery"
    );

    // 2. Reopen at epoch 2 after clean shutdown, then inject an uncertain DeadlineExceeded error
    //    during physical store.delete: root.sweeping MUST remain pinned fail-closed so remote
    //    handoff requires drained_sweep.
    drop(c);
    let cp2 = Checkpoint::acquire_after_drain(protected.clone(), &test_slot("items"), 2)?;
    let mut c2 = Coordinator::open_managed(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        None,
        "slot",
        3,
        cp2.clone(),
        binding.clone(),
    )?;
    c2.configure_spill(&spool, 4 << 20)?;
    c2.configure_compaction(CompactionLimits {
        memory: 16 << 20,
        l0_trigger: 4,
        ..Default::default()
    })?;
    for i in 7..=12i32 {
        c2.insert(vec![V::I32(i), V::Text(format!("row-{i}"))])?;
        c2.flush(i as u64 * 10, Crash::None)?;
    }
    let plan2 = c2.plan()?.execute()?;
    c2.finish(plan2, Crash::None)?;
    fault_store
        .fail_next_delete_uncertain
        .store(true, Ordering::Release);
    assert!(
        cp2.gc_table_online(&binding, cat.as_ref(), policy, &cancel)
            .is_err()
    );
    assert!(
        cp2.root().sweeping.is_some(),
        "uncertain store.delete timeout must keep root.sweeping pinned fail-closed"
    );
    Ok(())
}
