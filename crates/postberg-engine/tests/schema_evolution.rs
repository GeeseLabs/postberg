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
use std::sync::Arc;

use postberg_engine::Coordinator;
use postberg_engine::Crash;
use postberg_engine::checkpoint::Binding;
use postberg_engine::checkpoint::Checkpoint;
use postberg_engine::checkpoint::SlotIncarnation;
use postberg_engine::checkpoint::SourceRelationIncarnation;
use postberg_iceberg::LocalFsCatalog;
use postberg_iceberg::MemoryStore;
use postberg_index::EncodedPk;
use postberg_index::InMemoryPkIndex;
use postberg_index::LsmPkIndex;
use postberg_pg::Column;
use postberg_pg::ColumnDefault;
use postberg_pg::Event;
use postberg_pg::PgValue as V;
use postberg_pg::Relation;
use serde_json::json;

type TestResult<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn numeric_typmod(precision: i32, scale: i32) -> i32 {
    ((precision << 16) | (scale & 2047)) + 4
}

fn varchar_typmod(len: i32) -> i32 {
    len + 4
}

fn col(attnum: i16, name: &str, oid: u32, typmod: i32, key: bool, default: Option<V>) -> Column {
    Column {
        name: name.into(),
        oid,
        typmod,
        key,
        id: 0,
        attnum,
        initial_default: default.map(ColumnDefault),
    }
}

fn initial_relation() -> Relation {
    Relation {
        id: 42,
        namespace: "public".into(),
        name: "orders".into(),
        identity: b'd',
        columns: vec![
            col(1, "id", 20, -1, true, None),
            col(2, "score", 21, -1, false, None),
            col(3, "ratio", 700, -1, false, None),
            col(4, "tag", 1043, varchar_typmod(10), false, None),
            col(5, "price", 1700, numeric_typmod(10, 2), false, None),
            col(6, "legacy", 25, -1, false, None),
        ],
        attnum_field_ids: BTreeMap::new(),
        relfilenode: Some(9001),
        pk_attnums: Vec::new(),
    }
}

fn pk(id: i64) -> EncodedPk {
    EncodedPk::default().i64(id)
}

fn make_slot() -> SlotIncarnation {
    SlotIncarnation {
        slot_name: "slot".into(),
        creation_consistent_point_lsn: 10,
        created_at: 1,
        source_system_id: "sys".into(),
        database_oid: 2,
        plugin: "pgoutput".into(),
        publication_name: "pub".into(),
        publication_epoch: 1,
        timeline_id: 1,
        timeline_divergence_lsn: None,
        tables: BTreeMap::from([("orders".into(), 42)]),
        attributes: BTreeMap::new(),
    }
}

fn make_binding() -> Binding {
    Binding {
        source_relation_incarnation: SourceRelationIncarnation {
            source_system_id: "sys".into(),
            database_oid: 2,
            table_oid: 42,
            topology_generation: 1,
        },
        membership_epoch: 1,
        destination_catalog_id: "local".into(),
        table_uuid: String::new(),
        target_ref: "main".into(),
        destination_generation: 1,
        activation_id: "act".into(),
    }
}

#[test]
fn full_online_ddl_lifecycle_compaction_toast_and_cold_recovery() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path().join("table"))?);
    let idx_dir = dir.path().join("index");
    let cp_store = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(cp_store.clone(), &make_slot(), 1)?;

    // Epoch 0: initial snapshot rows.
    let idx = Arc::new(LsmPkIndex::open(&idx_dir)?);
    let mut c = Coordinator::open_managed(
        cat.clone(),
        idx,
        Some(initial_relation()),
        "slot",
        3,
        cp.clone(),
        make_binding(),
    )?;
    assert_eq!(c.state().last_column, 6);
    assert_eq!(
        c.relation().attnum_field_ids,
        BTreeMap::from([(1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6)])
    );
    let toast_text = "orig-tag-".repeat(600);
    c.insert(vec![
        V::I64(1),
        V::I16(10),
        V::F32(1.5),
        V::Text(toast_text.clone()),
        V::Decimal(1234),
        V::Text("old-legacy-1".into()),
    ])?;
    c.flush(100, Crash::None)?;

    // Epoch 1: ADD COLUMN status DEFAULT 'active', ADD COLUMN note (NULL), ADD COLUMN cnt int2
    // DEFAULT 7.
    let mut rel1 = c.relation().clone();
    rel1.columns.push(col(
        7,
        "status",
        25,
        -1,
        false,
        Some(V::Text("active".into())),
    ));
    rel1.columns.push(col(8, "note", 25, -1, false, None));
    rel1.columns
        .push(col(9, "cnt", 21, -1, false, Some(V::I16(7))));
    c.apply(Event::Relation(rel1))?;
    assert_eq!(c.state().epoch, 1);
    assert_eq!(c.state().last_column, 9);
    assert_eq!(c.relation().columns[6].id, 7);
    assert_eq!(c.relation().columns[7].id, 8);
    assert_eq!(c.relation().columns[8].id, 9);
    c.insert(vec![
        V::I64(2),
        V::I16(20),
        V::F32(2.25),
        V::Text("v1-tag".into()),
        V::Decimal(5678),
        V::Text("old-legacy-2".into()),
        V::Text("vip".into()),
        V::Text("memo".into()),
        V::I16(99),
    ])?;
    c.flush(200, Crash::None)?;

    // Verify Iceberg v3 metadata emitted initial-default & write-default for status and cnt.
    let meta1 = cat.metadata()?;
    let schemas1 = meta1["schemas"].as_array().unwrap();
    assert_eq!(schemas1.len(), 2);
    let schema1 = schemas1.last().unwrap();
    let status_field = schema1["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["id"] == 7)
        .unwrap();
    assert_eq!(status_field["initial-default"], json!("active"));
    assert_eq!(status_field["write-default"], json!("active"));
    let cnt_field = schema1["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["id"] == 9)
        .unwrap();
    assert_eq!(cnt_field["initial-default"], json!(7));

    // Epoch 2: RENAME tag -> label (attnum 4 MUST keep field_id 4!), widen score int2->int8,
    // ratio float4->float8, label varchar(10)->text, price numeric(10,2)->numeric(18,2),
    // cnt int2->int8 (initial_default MUST widen I16(7) -> I64(7)!),
    // DROP legacy (attnum 6) + ADD legacy DEFAULT 'reborn' (attnum 10 -> MUST get field_id 10,
    // NEVER 6!).
    let rel2 = Relation {
        id: 42,
        namespace: "public".into(),
        name: "orders".into(),
        identity: b'd',
        columns: vec![
            col(1, "id", 20, -1, true, None),
            col(2, "score", 20, -1, false, None),
            col(3, "ratio", 701, -1, false, None),
            col(4, "label", 25, -1, false, None),
            col(5, "price", 1700, numeric_typmod(18, 2), false, None),
            col(7, "status", 25, -1, false, None),
            col(8, "note", 25, -1, false, None),
            col(9, "cnt", 20, -1, false, None),
            col(10, "legacy", 25, -1, false, Some(V::Text("reborn".into()))),
        ],
        attnum_field_ids: BTreeMap::new(),
        relfilenode: Some(9002),
        pk_attnums: Vec::new(),
    };
    c.apply(Event::Relation(rel2))?;
    assert_eq!(c.state().epoch, 2);
    assert_eq!(c.state().last_column, 10);
    // Renamed `label` preserved field_id 4; re-added `legacy` got brand-new field_id 10!
    assert_eq!(c.relation().columns[3].name, "label");
    assert_eq!(c.relation().columns[3].id, 4);
    assert_eq!(c.relation().columns[8].name, "legacy");
    assert_eq!(c.relation().columns[8].id, 10);
    assert_eq!(
        c.relation().columns[7].initial_default,
        Some(ColumnDefault(V::I64(7)))
    );

    // Insert new row under Epoch 2 AND update pre-DDL row 1 with TOAST Unchanged on renamed/widened
    // columns!
    c.insert(vec![
        V::I64(3),
        V::I64(300_000_000_000),
        V::F64(3.125),
        V::Text("v2-label".into()),
        V::Decimal(999_999_999_999),
        V::Text("new".into()),
        V::Null,
        V::I64(42),
        V::Text("fresh-legacy-3".into()),
    ])?;
    c.update(
        vec![
            V::I64(1),
            V::Unchanged, // widened int2(10) -> int8(10) from Epoch 0 Parquet!
            V::Unchanged, // widened float4(1.5) -> float8(1.5) from Epoch 0 Parquet!
            V::Unchanged, // renamed tag -> label (field_id=4) from Epoch 0 Parquet!
            V::Decimal(1234),
            V::Unchanged, // missing in Epoch 0 Parquet -> initial_default "active"!
            V::Text("updated-note".into()),
            V::Unchanged, // missing in Epoch 0 Parquet -> widened initial_default I64(7)!
            V::Unchanged, // dropped field_id=6, new field_id=10 -> initial_default "reborn"!
        ],
        None,
        false,
    )?;
    c.flush(300, Crash::None)?;

    let expected_live = BTreeMap::from([
        (
            pk(1),
            vec![
                V::I64(1),
                V::I64(10),
                V::F64(1.5),
                V::Text(toast_text.clone()),
                V::Decimal(1234),
                V::Text("active".into()),
                V::Text("updated-note".into()),
                V::I64(7),
                V::Text("reborn".into()),
            ],
        ),
        (
            pk(2),
            vec![
                V::I64(2),
                V::I64(20),
                V::F64(2.25),
                V::Text("v1-tag".into()),
                V::Decimal(5678),
                V::Text("vip".into()),
                V::Text("memo".into()),
                V::I64(99),
                V::Text("reborn".into()), // MUST NOT resurrect "old-legacy-2"!
            ],
        ),
        (
            pk(3),
            vec![
                V::I64(3),
                V::I64(300_000_000_000),
                V::F64(3.125),
                V::Text("v2-label".into()),
                V::Decimal(999_999_999_999),
                V::Text("new".into()),
                V::Null,
                V::I64(42),
                V::Text("fresh-legacy-3".into()),
            ],
        ),
    ]);
    assert_eq!(c.live()?, expected_live);

    // K-way compaction across mixed Epoch 0, Epoch 1, and Epoch 2 Parquet files!
    let ready = c.plan()?.execute()?;
    c.finish(ready, Crash::None)?;
    assert_eq!(c.state().files.len(), 1);
    assert_eq!(c.live()?, expected_live);

    // Cold recovery after wiping local LSM PK index completely!
    drop(c);
    std::fs::remove_dir_all(&idx_dir)?;
    let cp2 = Checkpoint::acquire_after_drain(cp_store, &make_slot(), 2)?;
    let idx2 = Arc::new(LsmPkIndex::open(&idx_dir)?);
    let mut recovered =
        Coordinator::open_managed(cat.clone(), idx2, None, "slot", 3, cp2, make_binding())?;
    assert_eq!(recovered.state().epoch, 2);
    assert_eq!(recovered.state().last_column, 10);
    assert_eq!(recovered.relation().columns[3].id, 4);
    assert_eq!(recovered.relation().columns[8].id, 10);
    assert_eq!(
        recovered.relation().attnum_field_ids.get(&6).copied(),
        Some(6)
    );
    assert_eq!(
        recovered.relation().attnum_field_ids.get(&10).copied(),
        Some(10)
    );
    assert_eq!(recovered.live()?, expected_live);

    // Drop & re-add `legacy` AGAIN after cold recovery -> must get field_id 11 (never 6 or 10!).
    let mut rel3 = recovered.relation().clone();
    rel3.columns.pop();
    rel3.columns.push(col(11, "legacy", 25, -1, false, None));
    recovered.apply(Event::Relation(rel3))?;
    assert_eq!(recovered.relation().columns[8].id, 11);
    assert_eq!(recovered.state().last_column, 11);
    recovered.flush(400, Crash::None)?;
    let live_after = recovered.live()?;
    for id in [1, 2, 3] {
        assert_eq!(
            live_after[&pk(id)][8],
            V::Null,
            "re-added legacy column with new field_id must read NULL for historical rows"
        );
    }

    let final_meta = cat.metadata()?;
    assert_eq!(final_meta["last-column-id"], json!(11));
    assert_eq!(final_meta["schemas"].as_array().unwrap().len(), 4);
    Ok(())
}

#[test]
fn intra_transaction_dml_then_ddl_then_dml_projects_atomically() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let idx = Arc::new(InMemoryPkIndex::default());
    let init = Relation {
        id: 7,
        namespace: "public".into(),
        name: "tx_ddl".into(),
        identity: b'd',
        columns: vec![
            col(1, "id", 20, -1, true, None),
            col(2, "qty", 21, -1, false, None),
            col(3, "drop_me", 25, -1, false, None),
        ],
        attnum_field_ids: BTreeMap::new(),
        relfilenode: Some(100),
        pk_attnums: Vec::new(),
    };
    let mut c = Coordinator::open(cat, idx, Some(init), "slot", 3)?;

    // Row 1 buffered before mid-transaction DDL.
    c.insert(vec![V::I64(1), V::I16(5), V::Text("gone".into())])?;

    // Mid-transaction DDL: widen qty int2->int8, drop drop_me, add status DEFAULT 'ok'.
    let evolved = Relation {
        id: 7,
        namespace: "public".into(),
        name: "tx_ddl".into(),
        identity: b'd',
        columns: vec![
            col(1, "id", 20, -1, true, None),
            col(2, "qty", 20, -1, false, None),
            col(4, "status", 25, -1, false, Some(V::Text("ok".into()))),
        ],
        attnum_field_ids: BTreeMap::new(),
        relfilenode: Some(101),
        pk_attnums: Vec::new(),
    };
    c.evolve(evolved)?;

    // Row 2 buffered after mid-transaction DDL.
    c.insert(vec![V::I64(2), V::I64(999), V::Text("custom".into())])?;
    c.flush(50, Crash::None)?;

    let live = c.live()?;
    assert_eq!(
        live[&pk(1)],
        vec![V::I64(1), V::I64(5), V::Text("ok".into())]
    );
    assert_eq!(
        live[&pk(2)],
        vec![V::I64(2), V::I64(999), V::Text("custom".into())]
    );
    Ok(())
}

#[test]
fn fail_closed_on_pk_changes_narrowing_resurrected_attnum_and_v2_defaults() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path().join("v3"))?);
    let idx = Arc::new(InMemoryPkIndex::default());
    let init = Relation {
        id: 7,
        namespace: "public".into(),
        name: "strict".into(),
        identity: b'd',
        columns: vec![
            col(1, "id", 23, -1, true, None),
            col(2, "big", 20, -1, false, None),
            col(3, "dbl", 701, -1, false, None),
            col(4, "txt", 25, -1, false, None),
            col(5, "dec", 1700, numeric_typmod(18, 2), false, None),
        ],
        attnum_field_ids: BTreeMap::new(),
        relfilenode: Some(10),
        pk_attnums: Vec::new(),
    };
    let mut c = Coordinator::open(cat, idx, Some(init), "slot", 3)?;
    c.insert(vec![
        V::I32(1),
        V::I64(100),
        V::F64(1.25),
        V::Text("hello".into()),
        V::Decimal(100),
    ])?;
    c.flush(10, Crash::None)?;

    // 1. Widening a PK column (int4 -> int8) MUST fail closed.
    let mut pk_widen = c.relation().clone();
    pk_widen.columns[0].oid = 20;
    let err = c.evolve(pk_widen).unwrap_err();
    assert!(
        err.to_string()
            .contains("primary key change requires resnapshot")
    );

    // 2. Adding a second PK column MUST fail closed.
    let mut pk_add = c.relation().clone();
    pk_add.columns[1].key = true;
    assert!(c.evolve(pk_add).is_err());

    // 3. Narrowing int8 -> int4 MUST fail closed.
    let mut narrow_int = c.relation().clone();
    narrow_int.columns[1].oid = 23;
    let err = c.evolve(narrow_int).unwrap_err();
    assert!(err.to_string().contains("incompatible type change"));

    // 4. Narrowing float8 -> float4 MUST fail closed.
    let mut narrow_flt = c.relation().clone();
    narrow_flt.columns[2].oid = 700;
    assert!(c.evolve(narrow_flt).is_err());

    // 5. Narrowing text -> varchar(10) MUST fail closed.
    let mut narrow_txt = c.relation().clone();
    narrow_txt.columns[3].oid = 1043;
    narrow_txt.columns[3].typmod = varchar_typmod(10);
    assert!(c.evolve(narrow_txt).is_err());

    // 6. Narrowing numeric(18,2) -> numeric(10,2) and changing scale numeric(18,2) -> numeric(18,3)
    //    MUST fail closed.
    let mut narrow_dec = c.relation().clone();
    narrow_dec.columns[4].typmod = numeric_typmod(10, 2);
    assert!(c.evolve(narrow_dec).is_err());
    let mut scale_dec = c.relation().clone();
    scale_dec.columns[4].typmod = numeric_typmod(18, 3);
    assert!(c.evolve(scale_dec).is_err());

    // 7. Incompatible type text -> int4 MUST fail closed.
    let mut incompat = c.relation().clone();
    incompat.columns[3].oid = 23;
    assert!(c.evolve(incompat).is_err());

    // 8. Dropping attnum 5 and later attempting to resurrect attnum 5 MUST fail closed.
    let mut dropped = c.relation().clone();
    dropped.columns.pop();
    c.evolve(dropped)?;
    c.flush(20, Crash::None)?;
    let mut resurrected = c.relation().clone();
    resurrected
        .columns
        .push(col(5, "reborn", 25, -1, false, None));
    assert!(c.evolve(resurrected).is_err());

    // 9. Iceberg v2 rejects non-null ADD COLUMN DEFAULT once data files exist.
    let cat_v2 = Arc::new(LocalFsCatalog::new(dir.path().join("v2"))?);
    let idx_v2 = Arc::new(InMemoryPkIndex::default());
    let mut c2 = Coordinator::open(
        cat_v2,
        idx_v2,
        Some(Relation {
            id: 8,
            namespace: "public".into(),
            name: "v2_tbl".into(),
            identity: b'd',
            columns: vec![col(1, "id", 20, -1, true, None)],
            attnum_field_ids: BTreeMap::new(),
            relfilenode: Some(20),
            pk_attnums: Vec::new(),
        }),
        "slot",
        2,
    )?;
    c2.insert(vec![V::I64(1)])?;
    c2.flush(10, Crash::None)?;
    let mut add_def_v2 = c2.relation().clone();
    add_def_v2.columns.push(col(
        2,
        "status",
        25,
        -1,
        false,
        Some(V::Text("active".into())),
    ));
    let err = c2.evolve(add_def_v2).unwrap_err();
    assert!(err.to_string().contains("format-version 3"));
    // Nullable ADD COLUMN (no default) still succeeds on v2.
    let mut add_null_v2 = c2.relation().clone();
    add_null_v2
        .columns
        .push(col(2, "note", 25, -1, false, None));
    c2.evolve(add_null_v2)?;
    c2.flush(20, Crash::None)?;
    assert_eq!(c2.live()?[&pk(1)], vec![V::I64(1), V::Null]);
    Ok(())
}
