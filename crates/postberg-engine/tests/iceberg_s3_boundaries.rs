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

#[expect(dead_code, reason = "shared test helper module")]
mod common;

use std::sync::Arc;

use common::managed;
use common::row;
use common::slot;
use postberg_engine::Coordinator;
use postberg_engine::Crash;
use postberg_engine::checkpoint::Checkpoint;
use postberg_iceberg::CatalogError;
use postberg_iceberg::Exclusion;
use postberg_iceberg::IcebergCatalog;
use postberg_iceberg::LocalStore;
use postberg_iceberg::MANAGED_BY_GOOSEFLOW;
use postberg_iceberg::MANAGED_BY_POSTBERG;
use postberg_iceberg::MANAGED_BY_PROPERTY;
use postberg_iceberg::MemoryStore;
use postberg_iceberg::Retention;
use postberg_iceberg::S3CasCatalog;
use postberg_iceberg::Store;
use postberg_iceberg::WriteOrigin;
use postberg_iceberg::read_parquet;
use postberg_iceberg::read_puffin;
use postberg_index::InMemoryPkIndex;
use postberg_pg::Column;
use postberg_pg::PgValue as V;
use postberg_pg::Relation;
use serde_json::json;

type TestResult<T = ()> = std::result::Result<T, exn::Exn>;

fn open_local_s3_cas(
    root: &std::path::Path,
    namespace: &str,
    table: &str,
    retention: Option<Retention>,
) -> TestResult<Arc<S3CasCatalog>> {
    let warehouse_store = Arc::new(LocalStore::new(root)?);
    let warehouse = warehouse_store.root().to_owned();
    let catalog = S3CasCatalog::from_stores(
        &warehouse,
        namespace,
        table,
        warehouse_store,
        |table_location| {
            let path = table_location
                .strip_prefix("file://")
                .expect("file:// table location");
            Ok(Arc::new(LocalStore::new(std::path::Path::new(path))?))
        },
    )?
    .governed(retention);
    Ok(Arc::new(catalog))
}

#[test]
fn s3_cas_temporal_and_bytea_primary_keys_round_trip() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let cat = open_local_s3_cas(dir.path(), "public", "partitioned_events", None)?;

    let rel = Relation {
        id: 42,
        namespace: "public".into(),
        name: "partitioned_events".into(),
        identity: b'd',
        columns: vec![
            Column {
                name: "id".into(),
                oid: 20,
                typmod: -1,
                key: true,
                id: 1,
                attnum: 1,
                initial_default: None,
            },
            Column {
                name: "day".into(),
                oid: 1082,
                typmod: -1,
                key: true,
                id: 2,
                attnum: 2,
                initial_default: None,
            },
            Column {
                name: "created_at".into(),
                oid: 1114,
                typmod: -1,
                key: true,
                id: 3,
                attnum: 3,
                initial_default: None,
            },
            Column {
                name: "updated_at".into(),
                oid: 1184,
                typmod: -1,
                key: true,
                id: 4,
                attnum: 4,
                initial_default: None,
            },
            Column {
                name: "tag".into(),
                oid: 17,
                typmod: -1,
                key: true,
                id: 5,
                attnum: 5,
                initial_default: None,
            },
            Column {
                name: "payload".into(),
                oid: 25,
                typmod: -1,
                key: false,
                id: 6,
                attnum: 6,
                initial_default: None,
            },
        ],
        attnum_field_ids: [(1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6)]
            .into_iter()
            .collect(),
        relfilenode: Some(0),
        pk_attnums: Vec::new(),
    };

    let row1 = vec![
        V::I64(1),
        V::Date(20_454),
        V::Timestamp(1_767_225_600_000_000),
        V::Timestamp(1_767_225_600_123_456),
        V::Bytes(vec![0x00, 0xde, 0xad, 0xbe, 0xef]),
        V::Text("v1".into()),
    ];
    let row1_updated = vec![
        V::I64(1),
        V::Date(20_454),
        V::Timestamp(1_767_225_600_000_000),
        V::Timestamp(1_767_225_600_123_456),
        V::Bytes(vec![0x00, 0xde, 0xad, 0xbe, 0xef]),
        V::Text("v2".into()),
    ];
    let row2 = vec![
        V::I64(2),
        V::Date(20_455),
        V::Timestamp(1_767_312_000_000_000),
        V::Timestamp(1_767_312_000_000_000),
        V::Bytes(vec![0x01, 0x02]),
        V::Text("ephemeral".into()),
    ];

    let mut coord = Coordinator::open(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(rel.clone()),
        "slot",
        3,
    )?;
    coord.insert(row1.clone())?;
    coord.insert(row2.clone())?;
    coord.flush(10, Crash::None)?;

    coord.update(row1_updated.clone(), Some(&row1), false)?;
    coord.delete(&row2)?;
    coord.flush(20, Crash::None)?;

    let state = cat.load()?.expect("committed state");
    let store = cat.store();
    let stored_rel: Relation = serde_json::from_value(state.relation)?;
    let mut live_rows = Vec::new();
    for f in state.files.values() {
        let mut mask = Default::default();
        if let Some(d) = &f.delete {
            let mut vectors = read_puffin(&store.get(&d.path)?)?;
            mask = vectors.remove(&f.path).unwrap();
        }
        let mut pos = 0;
        for batch in read_parquet(store.get(&f.path)?)? {
            for i in 0..batch.num_rows() {
                if !mask.contains(pos) {
                    live_rows.push(stored_rel.row(&batch, i)?);
                }
                pos += 1;
            }
        }
    }
    assert_eq!(live_rows, vec![row1_updated]);
    Ok(())
}

#[test]
fn s3_cas_gc_sweeps_retired_v_versioned_uuid_metadata_files() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let policy = Retention::Postberg {
        exclusion: Exclusion::VerifiedCutover,
        list_delete_granted: true,
        min_snapshots_to_keep: Some(1),
        max_snapshot_age_hours: None,
        max_snapshot_age_ms: None,
    };
    let cat = open_local_s3_cas(dir.path(), "public", "events", Some(policy))?;
    let protected = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(protected, &slot(), 1)?;
    cp.trust_external_replacements();

    let mut coord = managed(
        cat.clone(),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    for step in 1..=3u64 {
        coord.insert(row(&format!("k{step}")))?;
        coord.flush(step * 10, Crash::None)?;
    }

    let b = cp.table("7:1").unwrap().binding;
    let store = cat.store();
    let (active_meta, active_loc) = cat.metadata_with_location()?;
    let active_loc = active_loc.expect("active metadata location");
    assert!(
        active_loc.contains("/metadata/v") && active_loc.ends_with(".metadata.json"),
        "expected v<ver>-<uuid>.metadata.json, got {active_loc}"
    );

    // Plant:
    // 1. A genuinely retired v0-<uuid>.metadata.json belonging to this table (evicted from
    //    metadata-log)
    // 2. An unrelated operator backup metadata file
    // 3. A future in-flight writer metadata file (v9999-<uuid>.metadata.json)
    let retired_v0 = format!(
        "{}/metadata/v0-11111111-1111-1111-1111-111111111111.metadata.json",
        store.root()
    );
    let user_backup = format!("{}/metadata/userbackup.metadata.json", store.root());
    let inflight_future = format!(
        "{}/metadata/v9999-22222222-2222-2222-2222-222222222222.metadata.json",
        store.root()
    );

    let mut retired_doc = active_meta.clone();
    retired_doc["last-sequence-number"] = json!(0);
    retired_doc["last-updated-ms"] = json!(1);
    store.put(&retired_v0, serde_json::to_vec(&retired_doc)?)?;
    store.put(&user_backup, br#"{"backup":true}"#.to_vec())?;
    let mut future_doc = active_meta;
    future_doc["last-sequence-number"] = json!(9999);
    store.put(&inflight_future, serde_json::to_vec(&future_doc)?)?;

    let report = cp.gc_table(&b, &*cat, policy)?;
    assert!(!report.expired_snapshots.is_empty());
    assert_eq!(
        report.deleted_metadata_files, 1,
        "retired v0-<uuid>.metadata.json must be swept"
    );
    assert!(
        store.get(&retired_v0).is_err(),
        "retired v0-<uuid>.metadata.json should be physically deleted"
    );
    assert!(
        store.get(&user_backup).is_ok(),
        "unrelated backup metadata file must survive"
    );
    assert!(
        store.get(&inflight_future).is_ok(),
        "in-flight future metadata file must survive"
    );
    let (_, post_gc_loc) = cat.metadata_with_location()?;
    assert!(
        store
            .get(&post_gc_loc.expect("post-gc active location"))
            .is_ok(),
        "active metadata file must survive"
    );
    Ok(())
}

#[test]
fn s3_cas_coordinator_enforces_managed_by_postberg_ownership() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let cat = open_local_s3_cas(dir.path(), "public", "orders", None)?;

    let rel = Relation {
        id: 7,
        namespace: "public".into(),
        name: "orders".into(),
        identity: b'd',
        columns: vec![
            Column {
                name: "id".into(),
                oid: 25,
                typmod: -1,
                key: true,
                id: 1,
                attnum: 1,
                initial_default: None,
            },
            Column {
                name: "val".into(),
                oid: 25,
                typmod: -1,
                key: false,
                id: 2,
                attnum: 2,
                initial_default: None,
            },
        ],
        attnum_field_ids: [(1, 1), (2, 2)].into_iter().collect(),
        relfilenode: Some(0),
        pk_attnums: Vec::new(),
    };

    // 1. Coordinator-created S3-CAS table is stamped goose.managed_by = "postberg"
    // and protected against ad-hoc writes/drops.
    let mut coord = Coordinator::open(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(rel.clone()),
        "slot",
        3,
    )?;
    coord.insert(row("k1"))?;
    coord.flush(10, Crash::None)?;

    let meta = cat.metadata()?;
    assert_eq!(meta["properties"][MANAGED_BY_PROPERTY], MANAGED_BY_POSTBERG);

    let ident = cat
        .inner()
        .list_tables(&cat.inner().list_namespaces(None).unwrap()[0])
        .unwrap()
        .into_iter()
        .find(|t| t.name == "orders")
        .expect("orders table ident");
    let loaded = cat.inner().load_table(&ident).unwrap();
    let adhoc_err = cat
        .inner()
        .commit_table(&ident, &loaded.etag, &loaded.metadata)
        .unwrap_err();
    assert!(
        matches!(
            adhoc_err.downcast_ref::<CatalogError>(),
            Some(CatalogError::OwnershipConflict {
                managed_by,
                writer,
                ..
            }) if managed_by == MANAGED_BY_POSTBERG && writer == "adhoc"
        ),
        "expected OwnershipConflict on ad-hoc commit, got: {adhoc_err}"
    );
    let drop_err = cat.inner().drop_table(&ident, false).unwrap_err();
    assert!(
        matches!(
            drop_err.downcast_ref::<CatalogError>(),
            Some(CatalogError::OwnershipConflict {
                managed_by,
                writer,
                ..
            }) if managed_by == MANAGED_BY_POSTBERG && writer == "adhoc"
        ),
        "expected OwnershipConflict on ad-hoc drop, got: {drop_err}"
    );

    // 2. Coordinator::open fails closed when targeting a foreign-managed (gooseflow) table.
    let foreign_dir = tempfile::tempdir()?;
    let foreign_cat = open_local_s3_cas(foreign_dir.path(), "public", "flow_orders", None)?;
    // Seed a table managed by gooseflow using an explicit gooseflow write origin.
    let mut seed_meta = meta.clone();
    seed_meta["location"] = json!(foreign_cat.table_location());
    seed_meta["snapshots"] = json!([]);
    seed_meta["snapshot-log"] = json!([]);
    seed_meta["metadata-log"] = json!([]);
    seed_meta["refs"] = json!({});
    seed_meta["last-sequence-number"] = json!(0);
    seed_meta["next-row-id"] = json!(0);
    seed_meta
        .as_object_mut()
        .unwrap()
        .remove("current-snapshot-id");
    seed_meta["properties"][MANAGED_BY_PROPERTY] = json!(MANAGED_BY_GOOSEFLOW);
    let foreign_ns = ident.namespace.clone();
    foreign_cat
        .inner()
        .create_namespace(&foreign_ns, std::collections::BTreeMap::new())
        .unwrap();
    let foreign_ident = {
        let mut i = ident.clone();
        i.name = "flow_orders".into();
        i
    };
    let foreign_handle = foreign_cat
        .inner()
        .table_handle(foreign_ident, foreign_cat.table_location())
        .unwrap()
        .with_write_origin(WriteOrigin::managed(MANAGED_BY_GOOSEFLOW));
    let foreign_bytes = serde_json::to_vec(&seed_meta)?;
    goose_iceberg_catalog_cas_create(&foreign_handle, &foreign_bytes)?;

    let err = match Coordinator::open(
        foreign_cat,
        Arc::new(InMemoryPkIndex::default()),
        Some(rel.clone()),
        "slot",
        3,
    ) {
        Ok(_) => panic!("expected Coordinator::open to reject foreign-managed table"),
        Err(err) => err,
    };
    assert!(
        matches!(
            postberg_engine::find_error::<CatalogError>(&err),
            Some(CatalogError::OwnershipConflict {
                managed_by,
                writer,
                ..
            }) if managed_by == MANAGED_BY_GOOSEFLOW && writer == MANAGED_BY_POSTBERG
        ),
        "expected OwnershipConflict from Coordinator::open, got: {err}"
    );

    // 3. Coordinator::open accepts an unmanaged pre-v1.0 table and stamps goose.managed_by on
    //    flush.
    let legacy_dir = tempfile::tempdir()?;
    let legacy_cat = open_local_s3_cas(legacy_dir.path(), "public", "legacy_orders", None)?;
    seed_meta["location"] = json!(legacy_cat.table_location());
    seed_meta["properties"]
        .as_object_mut()
        .unwrap()
        .remove(MANAGED_BY_PROPERTY);
    legacy_cat
        .inner()
        .create_namespace(&foreign_ns, std::collections::BTreeMap::new())
        .unwrap();
    let legacy_ident = {
        let mut i = ident;
        i.name = "legacy_orders".into();
        i
    };
    let legacy_handle = legacy_cat
        .inner()
        .table_handle(legacy_ident, legacy_cat.table_location())
        .unwrap();
    let legacy_bytes = serde_json::to_vec(&seed_meta)?;
    goose_iceberg_catalog_cas_create(&legacy_handle, &legacy_bytes)?;

    let mut legacy_coord = Coordinator::open(
        legacy_cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(rel),
        "slot",
        3,
    )?;
    legacy_coord.insert(row("k1"))?;
    legacy_coord.flush(10, Crash::None)?;
    assert_eq!(
        legacy_cat.metadata()?["properties"][MANAGED_BY_PROPERTY],
        MANAGED_BY_POSTBERG
    );
    Ok(())
}

fn goose_iceberg_catalog_cas_create(
    handle: &impl postberg_iceberg::GooseCatalog,
    metadata: &[u8],
) -> TestResult<()> {
    handle
        .compare_and_swap(None, metadata)
        .map_err(|e| exn::Exn::new(postberg_iceberg::IcebergError::new(e.to_string())))?;
    Ok(())
}
