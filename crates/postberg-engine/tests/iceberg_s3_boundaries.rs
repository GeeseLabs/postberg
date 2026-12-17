// Copyright 2026 Postberg Developers
//
// Licensed under the Elastic License 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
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
use postberg_iceberg::Exclusion;
use postberg_iceberg::IcebergCatalog;
use postberg_iceberg::LocalStore;
use postberg_iceberg::MemoryStore;
use postberg_iceberg::Retention;
use postberg_iceberg::S3CasCatalog;
use postberg_iceberg::Store;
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
    let policy = Retention::postberg(Exclusion::VerifiedCutover, true);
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
