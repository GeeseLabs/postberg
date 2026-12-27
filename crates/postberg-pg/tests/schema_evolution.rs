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

use postberg_pg::CatalogColumnInfo;
use postberg_pg::CatalogRelationInfo;
use postberg_pg::Column;
use postberg_pg::ColumnDefault;
use postberg_pg::PgValue as V;
use postberg_pg::Relation;
use postberg_pg::Result;
use postberg_pg::contract_evidence_compatible;
use postberg_pg::resolve_wire_relation;
use postberg_pg::safe_type_evolution;
use postberg_pg::validate_live_catalog_against_relation;
use postberg_pg::xid_precedes_or_eq;
use serde_json::json;

fn numeric_typmod(precision: i32, scale: i32) -> i32 {
    ((precision << 16) | (scale & 2047)) + 4
}

fn varchar_typmod(len: i32) -> i32 {
    len + 4
}

fn evidence(
    pub_xmin: &str,
    pr_xmin: &str,
    table_oid: u32,
    replident: &str,
    attrs: serde_json::Value,
    pk_oid: u32,
    indkey: &[i16],
) -> String {
    json!([
        100,
        pub_xmin,
        "(0,1)",
        200,
        pr_xmin,
        "(0,2)",
        table_oid,
        replident,
        attrs,
        pk_oid,
        300,
        indkey,
        [1978],
        [0],
        [0]
    ])
    .to_string()
}

#[test]
fn safe_type_evolution_widening_and_narrowing_matrix() -> Result<()> {
    // Allowed lossless widenings and identical types.
    assert!(safe_type_evolution(21, -1, 21, -1)?);
    assert!(safe_type_evolution(21, -1, 23, -1)?);
    assert!(safe_type_evolution(21, -1, 20, -1)?);
    assert!(safe_type_evolution(23, -1, 20, -1)?);
    assert!(safe_type_evolution(700, -1, 701, -1)?);
    assert!(safe_type_evolution(
        1043,
        varchar_typmod(10),
        1043,
        varchar_typmod(50)
    )?);
    assert!(safe_type_evolution(1043, varchar_typmod(10), 1043, -1)?);
    assert!(safe_type_evolution(1043, varchar_typmod(10), 25, -1)?);
    assert!(safe_type_evolution(25, -1, 1043, -1)?);
    assert!(safe_type_evolution(
        1700,
        numeric_typmod(10, 2),
        1700,
        numeric_typmod(18, 2)
    )?);
    assert!(safe_type_evolution(1700, -1, 1700, -1)?);

    // Rejected narrowings and incompatible rewrites.
    for (old_oid, old_tm, new_oid, new_tm) in [
        (20, -1, 23, -1),                                           // int8 -> int4
        (20, -1, 21, -1),                                           // int8 -> int2
        (23, -1, 21, -1),                                           // int4 -> int2
        (701, -1, 700, -1),                                         // float8 -> float4
        (25, -1, 1043, varchar_typmod(20)),                         // text -> varchar(20)
        (1043, varchar_typmod(50), 1043, varchar_typmod(10)),       // varchar(50) -> varchar(10)
        (1043, -1, 1043, varchar_typmod(10)),                       // varchar -> varchar(10)
        (1700, numeric_typmod(18, 2), 1700, numeric_typmod(10, 2)), // precision shrink
        (1700, numeric_typmod(10, 2), 1700, numeric_typmod(10, 3)), // scale change
        (1700, numeric_typmod(10, 2), 1700, -1),                    // bounded -> unbounded numeric
        (1700, -1, 1700, numeric_typmod(18, 10)),                   // unbounded -> bounded numeric
        (25, -1, 23, -1),                                           // text -> int4
        (23, -1, 25, -1),                                           // int4 -> text
        (25, -1, 3802, -1),                                         // text -> jsonb
        (1042, varchar_typmod(5), 25, -1),                          // bpchar -> text
        (1114, -1, 1184, -1),                                       // timestamp -> timestamptz
        (1082, -1, 1114, -1),                                       // date -> timestamp
    ] {
        assert!(
            !safe_type_evolution(old_oid, old_tm, new_oid, new_tm)?,
            "expected ({old_oid},{old_tm}) -> ({new_oid},{new_tm}) to be rejected"
        );
    }
    Ok(())
}

#[test]
fn iceberg_default_json_serialization_and_widening() -> Result<()> {
    let mk = |oid: u32, typmod: i32| Column {
        name: "c".into(),
        oid,
        typmod,
        key: false,
        id: 2,
        attnum: 2,
        initial_default: None,
    };
    assert_eq!(V::Null.to_iceberg_default_json(&mk(23, -1))?, None);
    assert_eq!(
        V::Bool(true).to_iceberg_default_json(&mk(16, -1))?,
        Some(json!(true))
    );
    assert_eq!(
        V::I16(7).to_iceberg_default_json(&mk(21, -1))?,
        Some(json!(7))
    );
    assert_eq!(
        V::I32(-42).to_iceberg_default_json(&mk(23, -1))?,
        Some(json!(-42))
    );
    assert_eq!(
        V::I64(9_000_000_000).to_iceberg_default_json(&mk(20, -1))?,
        Some(json!(9_000_000_000i64))
    );
    assert_eq!(
        V::Decimal(1234).to_iceberg_default_json(&mk(1700, numeric_typmod(10, 2)))?,
        Some(json!("12.34"))
    );
    assert_eq!(
        V::Decimal(-5).to_iceberg_default_json(&mk(1700, numeric_typmod(10, 2)))?,
        Some(json!("-0.05"))
    );
    assert_eq!(
        V::Text("active".into()).to_iceberg_default_json(&mk(25, -1))?,
        Some(json!("active"))
    );
    assert_eq!(
        V::Bytes(vec![0xde, 0xad]).to_iceberg_default_json(&mk(17, -1))?,
        Some(json!("dead"))
    );
    assert_eq!(
        V::Date(19_723).to_iceberg_default_json(&mk(1082, -1))?,
        Some(json!("2024-01-01"))
    );
    assert_eq!(
        V::Timestamp(946_684_800_123_456).to_iceberg_default_json(&mk(1114, -1))?,
        Some(json!("2000-01-01T00:00:00.123456"))
    );
    assert_eq!(
        V::Timestamp(946_684_800_000_000).to_iceberg_default_json(&mk(1184, -1))?,
        Some(json!("2000-01-01T00:00:00+00:00"))
    );
    assert_eq!(
        V::Uuid([0xab; 16]).to_iceberg_default_json(&mk(2950, -1))?,
        Some(json!("abababab-abab-abab-abab-abababababab"))
    );
    assert!(
        V::Text(r#"{"active":true,"n":1}"#.into())
            .to_iceberg_default_json(&mk(3802, -1))
            .is_err()
    );
    assert_eq!(V::Null.to_iceberg_default_json(&mk(3802, -1))?, None);
    assert_eq!(
        V::Text(r#"{"active":true}"#.into())
            .to_iceberg_default_json_for_version(&mk(3802, -1), 2)?,
        Some(json!(r#"{"active":true}"#))
    );
    assert!(
        V::F64(f64::NAN)
            .to_iceberg_default_json(&mk(701, -1))
            .is_err()
    );

    // Value widening for initial_default preservation across ALTER COLUMN TYPE.
    assert_eq!(V::I16(7).widen(&mk(21, -1), &mk(20, -1))?, V::I64(7));
    assert_eq!(
        V::F32(1.5).widen(&mk(700, -1), &mk(701, -1))?,
        V::F64(1.5f32 as f64)
    );
    assert_eq!(
        V::Decimal(1234).widen(
            &mk(1700, numeric_typmod(10, 2)),
            &mk(1700, numeric_typmod(18, 2))
        )?,
        V::Decimal(1234)
    );
    assert!(V::I64(7).widen(&mk(20, -1), &mk(23, -1)).is_err());
    Ok(())
}

#[test]
fn contract_evidence_compatibility_allows_safe_ddl_and_rejects_tampering() -> Result<()> {
    let base = evidence(
        "10",
        "20",
        1000,
        "d",
        json!([
            [1, "id", 20, -1],
            [2, "score", 21, -1],
            [3, "tag", 1043, varchar_typmod(10)],
            [4, "price", 1700, numeric_typmod(10, 2)],
            [5, "legacy", 25, -1]
        ]),
        400,
        &[1],
    );

    // Safe online DDL: rename tag->label, widen score/label/price, drop legacy, add status & re-add
    // legacy.
    let evolved = evidence(
        "10",
        "20",
        1000,
        "d",
        json!([
            [1, "id", 20, -1],
            [2, "score", 20, -1],
            [3, "label", 25, -1],
            [4, "price", 1700, numeric_typmod(18, 2)],
            [6, "status", 25, -1],
            [7, "legacy", 25, -1]
        ]),
        400,
        &[1],
    );
    contract_evidence_compatible(&base, &evolved)?;

    // Reject publication xmin tampering.
    let bad_pub = evidence("11", "20", 1000, "d", json!([[1, "id", 20, -1]]), 400, &[1]);
    assert!(contract_evidence_compatible(&base, &bad_pub).is_err());

    // Reject PK constraint OID change (DROP CONSTRAINT + ADD PRIMARY KEY).
    let bad_pk_oid = evidence("10", "20", 1000, "d", json!([[1, "id", 20, -1]]), 401, &[1]);
    assert!(contract_evidence_compatible(&base, &bad_pk_oid).is_err());

    // Reject PK column type change (even lossless-looking).
    let bad_pk_type = evidence(
        "10",
        "20",
        1000,
        "d",
        json!([[1, "id", 25, -1], [2, "score", 21, -1]]),
        400,
        &[1],
    );
    assert!(contract_evidence_compatible(&base, &bad_pk_type).is_err());

    // Reject non-PK type narrowing (numeric(10,2) -> numeric(8,2)).
    let bad_narrow = evidence(
        "10",
        "20",
        1000,
        "d",
        json!([[1, "id", 20, -1], [4, "price", 1700, numeric_typmod(8, 2)]]),
        400,
        &[1],
    );
    assert!(contract_evidence_compatible(&base, &bad_narrow).is_err());

    // Reject opaque non-JSON mismatch (preserves legacy byte-exact fence).
    assert!(contract_evidence_compatible("opaque-a", "opaque-b").is_err());
    contract_evidence_compatible("opaque-a", "opaque-a")?;

    // Real PG16 `json_build_array` serializes `int2vector` (`indkey`) as a
    // space-separated string and `oid` (`atttypid`) as a JSON string.
    let pg16_base = json!([
        100,
        "10",
        "(0,1)",
        200,
        "20",
        "(0,2)",
        1000,
        "d",
        [[1, "id", "20", -1], [2, "score", "21", -1]],
        400,
        300,
        "1",
        "1978",
        "0",
        "0"
    ])
    .to_string();
    let pg16_evolved = json!([
        100,
        "10",
        "(0,1)",
        200,
        "20",
        "(0,2)",
        1000,
        "d",
        [
            [1, "id", "20", -1],
            [2, "score", "20", -1],
            [3, "status", "25", -1]
        ],
        400,
        300,
        "1",
        "1978",
        "0",
        "0"
    ])
    .to_string();
    contract_evidence_compatible(&pg16_base, &pg16_evolved)?;
    let pg16_narrow = json!([
        100,
        "10",
        "(0,1)",
        200,
        "20",
        "(0,2)",
        1000,
        "d",
        [[1, "id", "20", -1], [2, "score", "21", -1]],
        400,
        300,
        "1",
        "1978",
        "0",
        "0"
    ])
    .to_string();
    assert!(contract_evidence_compatible(&pg16_evolved, &pg16_narrow).is_err());
    Ok(())
}

#[test]
fn resolve_wire_relation_and_startup_validation_enforce_attnum_and_volatile_defaults() -> Result<()>
{
    let current = Relation {
        id: 1000,
        namespace: "public".into(),
        name: "items".into(),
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
                name: "val".into(),
                oid: 20, // already widened to int8
                typmod: -1,
                key: false,
                id: 2,
                attnum: 2,
                initial_default: None,
            },
        ],
        attnum_field_ids: BTreeMap::from([(1, 1), (2, 2)]),
        relfilenode: Some(5000),
        pk_attnums: Vec::new(),
    };

    // Constant default (atthasmissing=true) resolves cleanly; extra ahead-of-stream column in PG is
    // tolerated.
    let wire = Relation {
        id: 1000,
        namespace: "public".into(),
        name: "items".into(),
        identity: b'd',
        columns: vec![
            Column {
                name: "id".into(),
                oid: 20,
                typmod: -1,
                key: true,
                id: 1,
                attnum: 0,
                initial_default: None,
            },
            Column {
                name: "val".into(),
                oid: 20,
                typmod: -1,
                key: false,
                id: 2,
                attnum: 0,
                initial_default: None,
            },
            Column {
                name: "status".into(),
                oid: 25,
                typmod: -1,
                key: false,
                id: 3,
                attnum: 0,
                initial_default: None,
            },
        ],
        attnum_field_ids: BTreeMap::new(),
        relfilenode: None,
        pk_attnums: Vec::new(),
    };
    let catalog = CatalogRelationInfo {
        relid: 1000,
        relfilenode: 5000,
        identity: b'd',
        columns: vec![
            CatalogColumnInfo {
                attnum: 1,
                name: "id".into(),
                oid: 20,
                typmod: -1,
                key: true,
                not_null: true,
                has_default: false,
                has_missing: false,
                missing_val_text: None,
                xmin: 100,
            },
            CatalogColumnInfo {
                attnum: 2,
                name: "val".into(),
                oid: 20,
                typmod: -1,
                key: false,
                not_null: false,
                has_default: false,
                has_missing: false,
                missing_val_text: None,
                xmin: 100,
            },
            CatalogColumnInfo {
                attnum: 3,
                name: "status".into(),
                oid: 25,
                typmod: -1,
                key: false,
                not_null: true,
                has_default: true,
                has_missing: true,
                missing_val_text: Some("active".into()),
                xmin: 101,
            },
            CatalogColumnInfo {
                attnum: 4,
                name: "later_col".into(),
                oid: 25,
                typmod: -1,
                key: false,
                not_null: false,
                has_default: false,
                has_missing: false,
                missing_val_text: None,
                xmin: 102,
            },
        ],
        pk_attnums: Vec::new(),
    };
    let resolved = resolve_wire_relation(&wire, &current, &catalog, Some(101))?;
    assert_eq!(resolved.columns[2].attnum, 3);
    assert_eq!(
        resolved.columns[2].initial_default,
        Some(ColumnDefault(V::Text("active".into())))
    );

    // Volatile / table-rewriting default (has_default=true, has_missing=false, relfilenode changed)
    // fails closed.
    let mut volatile_cat = catalog.clone();
    volatile_cat.relfilenode = 5001;
    volatile_cat.columns[2].has_missing = false;
    volatile_cat.columns[2].missing_val_text = None;
    let err = resolve_wire_relation(&wire, &current, &volatile_cat, Some(101)).unwrap_err();
    assert!(
        err.to_string()
            .contains("volatile or table-rewriting default"),
        "unexpected error: {err}"
    );

    // Startup validation catches offline narrowing (int8 -> int4) even if initial slot was int2.
    let mut narrowed_cat = catalog;
    narrowed_cat.columns[1].oid = 23;
    let err = validate_live_catalog_against_relation(&current, &narrowed_cat).unwrap_err();
    assert!(
        err.to_string().contains("incompatible type change"),
        "unexpected error: {err}"
    );
    Ok(())
}

#[test]
fn resolve_wire_relation_fences_lagged_concurrent_ddl_via_xmin_and_type() -> Result<()> {
    // Verify PostgreSQL modulo-2^32 XID comparison including special XIDs and wraparound.
    assert!(xid_precedes_or_eq(1, 10));
    assert!(xid_precedes_or_eq(2, 10));
    assert!(xid_precedes_or_eq(100, 100));
    assert!(xid_precedes_or_eq(100, 101));
    assert!(!xid_precedes_or_eq(102, 101));
    assert!(xid_precedes_or_eq(u32::MAX - 5, 10));
    assert!(!xid_precedes_or_eq(10, u32::MAX - 5));

    let current = Relation {
        id: 1000,
        namespace: "public".into(),
        name: "items".into(),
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
                name: "val".into(),
                oid: 23,
                typmod: -1,
                key: false,
                id: 2,
                attnum: 2,
                initial_default: None,
            },
        ],
        attnum_field_ids: BTreeMap::from([(1, 1), (2, 2)]),
        relfilenode: Some(5000),
        pk_attnums: Vec::new(),
    };

    // L1 (xid 100) added column `c1` (text) and L1 DML (xid 101) emitted this wire relation.
    let wire_l1 = Relation {
        id: 1000,
        namespace: "public".into(),
        name: "items".into(),
        identity: b'd',
        columns: vec![
            Column {
                name: "id".into(),
                oid: 20,
                typmod: -1,
                key: true,
                id: 1,
                attnum: 0,
                initial_default: None,
            },
            Column {
                name: "val".into(),
                oid: 23,
                typmod: -1,
                key: false,
                id: 2,
                attnum: 0,
                initial_default: None,
            },
            Column {
                name: "c1".into(),
                oid: 25,
                typmod: -1,
                key: false,
                id: 3,
                attnum: 0,
                initial_default: None,
            },
        ],
        attnum_field_ids: BTreeMap::new(),
        relfilenode: None,
        pk_attnums: Vec::new(),
    };

    let base_cols = vec![
        CatalogColumnInfo {
            attnum: 1,
            name: "id".into(),
            oid: 20,
            typmod: -1,
            key: true,
            not_null: true,
            has_default: false,
            has_missing: false,
            missing_val_text: None,
            xmin: 2, // FrozenTransactionId
        },
        CatalogColumnInfo {
            attnum: 2,
            name: "val".into(),
            oid: 23,
            typmod: -1,
            key: false,
            not_null: false,
            has_default: false,
            has_missing: false,
            missing_val_text: None,
            xmin: 105, // Benign metadata update on an unchanged tracked column
        },
    ];

    // 1. L2 renamed `c1` -> `c1_new` ahead of the stream: fails closed.
    let mut renamed_cat = CatalogRelationInfo {
        relid: 1000,
        relfilenode: 5000,
        identity: b'd',
        columns: base_cols.clone(),
        pk_attnums: Vec::new(),
    };
    renamed_cat.columns.push(CatalogColumnInfo {
        attnum: 3,
        name: "c1_new".into(),
        oid: 25,
        typmod: -1,
        key: false,
        not_null: false,
        has_default: false,
        has_missing: false,
        missing_val_text: None,
        xmin: 102,
    });
    let err = resolve_wire_relation(&wire_l1, &current, &renamed_cat, Some(101)).unwrap_err();
    assert!(
        err.to_string().contains("no longer matches live catalog"),
        "unexpected error: {err}"
    );

    // 2. L2 dropped `c1` ahead of the stream: fails closed.
    let dropped_cat = CatalogRelationInfo {
        relid: 1000,
        relfilenode: 5000,
        identity: b'd',
        columns: base_cols.clone(),
        pk_attnums: Vec::new(),
    };
    let err = resolve_wire_relation(&wire_l1, &current, &dropped_cat, Some(101)).unwrap_err();
    assert!(
        err.to_string().contains("no longer matches live catalog"),
        "unexpected error: {err}"
    );

    // 3. Adversarial L2: `DROP COLUMN c1; ADD COLUMN c1 DEFAULT 'v2'` (attnum 4, xmin 102 > 101):
    //    xmin fence catches the name-reused replacement column and fails closed.
    let mut drop_readd_cat = CatalogRelationInfo {
        relid: 1000,
        relfilenode: 5000,
        identity: b'd',
        columns: base_cols.clone(),
        pk_attnums: Vec::new(),
    };
    drop_readd_cat.columns.push(CatalogColumnInfo {
        attnum: 4,
        name: "c1".into(),
        oid: 25,
        typmod: -1,
        key: false,
        not_null: true,
        has_default: true,
        has_missing: true,
        missing_val_text: Some("v2".into()),
        xmin: 102,
    });
    let err = resolve_wire_relation(&wire_l1, &current, &drop_readd_cat, Some(101)).unwrap_err();
    assert!(
        err.to_string().contains("newer DDL transaction"),
        "unexpected error: {err}"
    );

    // 4. L2 widened `val` (int4 -> int8) ahead of L1's wire relation: fails closed.
    let mut retyped_cat = CatalogRelationInfo {
        relid: 1000,
        relfilenode: 5000,
        identity: b'd',
        columns: base_cols.clone(),
        pk_attnums: Vec::new(),
    };
    retyped_cat.columns[1].oid = 20;
    retyped_cat.columns.push(CatalogColumnInfo {
        attnum: 3,
        name: "c1".into(),
        oid: 25,
        typmod: -1,
        key: false,
        not_null: false,
        has_default: false,
        has_missing: false,
        missing_val_text: None,
        xmin: 100,
    });
    let err = resolve_wire_relation(&wire_l1, &current, &retyped_cat, Some(101)).unwrap_err();
    assert!(
        err.to_string()
            .contains("type changed ahead of replication stream"),
        "unexpected error: {err}"
    );

    // 5. Safe back-to-back L1 (`ADD c1`, xid 100) + L2 (`ADD c2`, xid 102): succeeds because
    //    matched `c1` has xmin 100 <= 101, unchanged `val` keeps its tracked attnum 2, and
    //    unmatched `c2` has xmin 102 > 101.
    let mut back_to_back_cat = CatalogRelationInfo {
        relid: 1000,
        relfilenode: 5000,
        identity: b'd',
        columns: base_cols.clone(),
        pk_attnums: Vec::new(),
    };
    back_to_back_cat.columns.push(CatalogColumnInfo {
        attnum: 3,
        name: "c1".into(),
        oid: 25,
        typmod: -1,
        key: false,
        not_null: false,
        has_default: false,
        has_missing: false,
        missing_val_text: None,
        xmin: 100,
    });
    back_to_back_cat.columns.push(CatalogColumnInfo {
        attnum: 4,
        name: "c2".into(),
        oid: 25,
        typmod: -1,
        key: false,
        not_null: false,
        has_default: false,
        has_missing: false,
        missing_val_text: None,
        xmin: 102,
    });
    let resolved = resolve_wire_relation(&wire_l1, &current, &back_to_back_cat, Some(101))?;
    assert_eq!(resolved.columns[2].attnum, 3);

    // 6. Unmatched catalog column with xmin <= stream xid fails closed.
    let mut missing_from_stream_cat = back_to_back_cat;
    missing_from_stream_cat.columns[3].xmin = 99;
    let err =
        resolve_wire_relation(&wire_l1, &current, &missing_from_stream_cat, Some(101)).unwrap_err();
    assert!(
        err.to_string()
            .contains("is missing from replication stream"),
        "unexpected error: {err}"
    );
    Ok(())
}
