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

use postberg_pg::CatalogColumnInfo;
use postberg_pg::CatalogRelationInfo;
use postberg_pg::Column;
use postberg_pg::Relation;
use postberg_pg::TruncateDisposition;
use postberg_pg::missing_pk_error;
use postberg_pg::partitioned_via_root_error;
use postberg_pg::resolve_wire_relation;
use postberg_pg::validate_live_catalog_against_relation;
use postberg_pg::validate_partition_truncate;

#[test]
fn missing_pk_diagnostics_explain_replica_identity_and_remediation() {
    let full = missing_pk_error("public", "audit_log", "f", None).to_string();
    assert!(full.contains("REPLICA IDENTITY FULL without a primary key"));
    assert!(full.contains("equality deletes"));
    assert!(full.contains(
        r#"ALTER TABLE "public"."audit_log" ADD COLUMN _postberg_id bigserial PRIMARY KEY;"#
    ));

    let full_with_idx =
        missing_pk_error("public", "events", "f", Some("events_uid_uniq")).to_string();
    assert!(full_with_idx.contains("REPLICA IDENTITY FULL without a primary key"));
    assert!(full_with_idx.contains(
        r#"ALTER TABLE "public"."events" ADD PRIMARY KEY USING INDEX "events_uid_uniq";"#
    ));

    let nothing = missing_pk_error("app", "scratch", "n", None).to_string();
    assert!(nothing.contains("REPLICA IDENTITY NOTHING"));
    assert!(nothing.contains("REPLICA IDENTITY DEFAULT or FULL"));

    let using_idx = missing_pk_error("public", "items", "i", Some("items_code_idx")).to_string();
    assert!(using_idx.contains("REPLICA IDENTITY USING INDEX"));
    assert!(using_idx.contains(r#"ADD PRIMARY KEY USING INDEX "items_code_idx""#));

    let default = missing_pk_error("public", "raw_rows", "d", None).to_string();
    assert!(default.contains("no primary key"));
    assert!(default.contains("Fix:"));
}

#[test]
fn partitioned_via_root_diagnostic_includes_exact_alter_publication_sql() {
    let msg = partitioned_via_root_error("public", "orders", "postberg_pub").to_string();
    assert!(msg.contains(r#"partitioned table "public"."orders""#));
    assert!(msg.contains("publish_via_partition_root = true"));
    assert!(
        msg.contains(
            r#"ALTER PUBLICATION "postberg_pub" SET (publish_via_partition_root = true);"#
        )
    );
}

#[test]
fn partition_truncate_validation_distinguishes_root_leaf_and_unrelated() {
    let root = 1000u32;
    let leaves = [1001u32, 1002u32];

    assert_eq!(
        validate_partition_truncate(root, &leaves, &[], &[root], false).unwrap(),
        TruncateDisposition::RootReset
    );
    assert_eq!(
        validate_partition_truncate(root, &leaves, &[], &[root, 1001, 1002], true).unwrap(),
        TruncateDisposition::RootReset
    );
    assert_eq!(
        validate_partition_truncate(root, &leaves, &[], &[9999], false).unwrap(),
        TruncateDisposition::Unrelated
    );
    let err = validate_partition_truncate(root, &leaves, &[], &[1001], false).unwrap_err();
    assert!(
        err.to_string().contains("direct partition TRUNCATE"),
        "unexpected error: {err}"
    );
}

#[test]
fn partitioned_add_column_with_default_fails_closed_without_atthasmissing() {
    let current = Relation {
        id: 2000,
        namespace: "public".into(),
        name: "events".into(),
        identity: b'd',
        columns: vec![Column {
            name: "id".into(),
            oid: 20,
            typmod: -1,
            key: true,
            id: 1,
            attnum: 1,
            initial_default: None,
        }],
        attnum_field_ids: [(1, 1)].into_iter().collect(),
        // Partitioned roots report relfilenode = 0 (COALESCE(pg_relation_filenode, 0)).
        relfilenode: Some(0),
    };
    let wire = Relation {
        id: 2000,
        namespace: "public".into(),
        name: "events".into(),
        identity: b'd',
        columns: vec![
            Column {
                name: "id".into(),
                oid: 20,
                typmod: -1,
                key: true,
                id: 0,
                attnum: 0,
                initial_default: None,
            },
            Column {
                name: "status".into(),
                oid: 25,
                typmod: -1,
                key: false,
                id: 0,
                attnum: 0,
                initial_default: None,
            },
        ],
        attnum_field_ids: Default::default(),
        relfilenode: None,
    };
    // Partitioned parent never sets atthasmissing on ADD COLUMN ... DEFAULT 'active'.
    let catalog_with_default = CatalogRelationInfo {
        relid: 2000,
        relfilenode: 0,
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
                name: "status".into(),
                oid: 25,
                typmod: -1,
                key: false,
                not_null: false,
                has_default: true,
                has_missing: false,
                missing_val_text: None,
                xmin: 101,
            },
        ],
    };
    assert!(
        resolve_wire_relation(&wire, &current, &catalog_with_default, Some(102)).is_err(),
        "partitioned ADD COLUMN ... DEFAULT without atthasmissing must fail closed"
    );
    assert!(
        validate_live_catalog_against_relation(&current, &catalog_with_default).is_err(),
        "startup validation must reject partitioned ADD COLUMN ... DEFAULT without atthasmissing"
    );

    // Pure nullable ADD COLUMN without a DEFAULT on a partitioned root succeeds safely.
    let mut catalog_nullable = catalog_with_default;
    catalog_nullable.columns[1].has_default = false;
    let resolved = resolve_wire_relation(&wire, &current, &catalog_nullable, Some(102)).unwrap();
    assert_eq!(resolved.columns.len(), 2);
    assert!(resolved.columns[1].initial_default.is_none());
    validate_live_catalog_against_relation(&current, &catalog_nullable).unwrap();
}

#[test]
fn smallint_writes_iceberg_compliant_int32_parquet_and_round_trips() {
    use arrow_schema::DataType;
    use postberg_pg::PgValue;

    let rel = Relation {
        id: 3000,
        namespace: "public".into(),
        name: "smallint_tbl".into(),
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
                name: "qty".into(),
                oid: 21,
                typmod: -1,
                key: false,
                id: 2,
                attnum: 2,
                initial_default: None,
            },
        ],
        attnum_field_ids: [(1, 1), (2, 2)].into_iter().collect(),
        relfilenode: Some(3000),
    };
    assert_eq!(rel.columns[1].iceberg_type().unwrap(), "int");
    assert_eq!(rel.columns[1].data_type().unwrap(), DataType::Int32);

    let batch = rel
        .batch(&[
            vec![PgValue::I64(1), PgValue::I16(-32768)],
            vec![PgValue::I64(2), PgValue::I16(32767)],
            vec![PgValue::I64(3), PgValue::Null],
        ])
        .unwrap();
    assert_eq!(batch.schema().field(1).data_type(), &DataType::Int32);
    assert_eq!(
        rel.row(&batch, 0).unwrap(),
        vec![PgValue::I64(1), PgValue::I16(-32768)]
    );
    assert_eq!(
        rel.row(&batch, 1).unwrap(),
        vec![PgValue::I64(2), PgValue::I16(32767)]
    );
    assert_eq!(
        rel.row(&batch, 2).unwrap(),
        vec![PgValue::I64(3), PgValue::Null]
    );
}
