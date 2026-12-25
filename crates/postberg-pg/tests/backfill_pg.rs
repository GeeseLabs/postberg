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

use std::collections::VecDeque;
use std::future::Future;
use std::time::Duration;

use exn::ResultExt;
use postberg_pg::*;
use uuid::Uuid;

fn run_paused(test: impl Future<Output = Result<()>>) -> Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .or_raise(|| PgError::new("build tokio runtime"))?
        .block_on(test)
}

fn baseline_input() -> SourceEquivalenceInput {
    SourceEquivalenceInput {
        server_version_num: 160004,
        is_in_recovery: false,
        database_encoding: "UTF8".into(),
        relation: RelationScope {
            relid: 1001,
            relkind: 'r',
            relispartition: false,
            legacy_inheritance_parents: vec![],
            legacy_inheritance_children: vec![],
            partition_topology: None,
        },
        replica_identity: ReplicaIdentity::Default,
        primary_key: Some(PrimaryKeyIndexInfo {
            index_oid: 2001,
            indisprimary: true,
            indisvalid: true,
            indisunique: true,
            indimmediate: true,
            condeferrable: false,
            indnkeyatts: 2,
            indkey: vec![1, 2],
        }),
        columns: vec![
            TableColumnMeta {
                attnum: 1,
                name: "tenant_id".into(),
                type_oid: 20,
                typmod: -1,
                attgenerated: String::new(),
                toast_eligible: false,
            },
            TableColumnMeta {
                attnum: 2,
                name: "id".into(),
                type_oid: 23,
                typmod: -1,
                attgenerated: String::new(),
                toast_eligible: false,
            },
            TableColumnMeta {
                attnum: 3,
                name: "amount".into(),
                type_oid: 20,
                typmod: -1,
                attgenerated: String::new(),
                toast_eligible: false,
            },
        ],
        publication: PublicationCoverage {
            pubinsert: true,
            pubupdate: true,
            pubdelete: true,
            pubtruncate: true,
            publish_via_partition_root: false,
            has_row_filter: false,
            has_column_list: false,
            explicit_or_all_tables: true,
        },
        rls: RlsStatus {
            relrowsecurity: false,
            relforcerowsecurity: false,
            role_is_superuser: false,
            role_bypassrls: false,
            role_owns_table: false,
        },
        allow_online_pk_updates: true,
    }
}

#[test]
fn source_equivalence_rejects_standby_deferrable_pk_and_alternate_using_index() -> Result<()> {
    let valid = baseline_input();
    let certified = validate_source_equivalence(&valid)?;
    assert_eq!(certified.pk_attnums, vec![1, 2]);
    assert_eq!(certified.pk_column_names, vec!["tenant_id", "id"]);

    // Hot standby rejected.
    let mut standby = baseline_input();
    standby.is_in_recovery = true;
    assert!(
        validate_source_equivalence(&standby)
            .unwrap_err()
            .to_string()
            .contains("hot standby")
    );

    // Deferrable PK (1 <-> 2 swap counterexample) rejected on both condeferrable and indimmediate.
    let mut deferrable = baseline_input();
    deferrable.primary_key.as_mut().unwrap().condeferrable = true;
    assert!(validate_source_equivalence(&deferrable).is_err());

    let mut non_immediate = baseline_input();
    non_immediate.primary_key.as_mut().unwrap().indimmediate = false;
    assert!(validate_source_equivalence(&non_immediate).is_err());

    let mut invalid_pk = baseline_input();
    invalid_pk.primary_key.as_mut().unwrap().indisvalid = false;
    assert!(validate_source_equivalence(&invalid_pk).is_err());

    // Alternate USING INDEX hiding PK update rejected; canonical PK index accepted; NOTHING
    // rejected.
    let mut alt_index = baseline_input();
    alt_index.replica_identity = ReplicaIdentity::Index { index_oid: 9999 };
    assert!(
        validate_source_equivalence(&alt_index)
            .unwrap_err()
            .to_string()
            .contains("USING INDEX")
    );

    let mut canonical_index = baseline_input();
    canonical_index.replica_identity = ReplicaIdentity::Index { index_oid: 2001 };
    assert!(validate_source_equivalence(&canonical_index).is_ok());

    let mut nothing_ri = baseline_input();
    nothing_ri.replica_identity = ReplicaIdentity::Nothing;
    assert!(
        validate_source_equivalence(&nothing_ri)
            .unwrap_err()
            .to_string()
            .contains("NOTHING")
    );

    // TOAST-eligible columns + online PK updates require REPLICA IDENTITY FULL.
    let mut toast_table = baseline_input();
    toast_table.columns.push(TableColumnMeta {
        attnum: 4,
        name: "payload".into(),
        type_oid: 25,
        typmod: -1,
        attgenerated: String::new(),
        toast_eligible: true,
    });
    assert!(
        validate_source_equivalence(&toast_table)
            .unwrap_err()
            .to_string()
            .contains("REPLICA IDENTITY FULL")
    );
    toast_table.replica_identity = ReplicaIdentity::Full;
    assert!(validate_source_equivalence(&toast_table).is_ok());

    Ok(())
}

#[test]
fn source_equivalence_excludes_include_columns_and_ignores_ri_full_wire_bitmap() -> Result<()> {
    let mut input = baseline_input();
    input.replica_identity = ReplicaIdentity::Full;
    // PK index covers (id, tenant_id) INCLUDE (amount).
    let pk = input.primary_key.as_mut().unwrap();
    pk.indnkeyatts = 2;
    pk.indkey = vec![2, 1, 3];

    let validated = validate_source_equivalence(&input)?;
    assert_eq!(validated.pk_attnums, vec![2, 1]);
    assert_eq!(validated.pk_column_names, vec!["id", "tenant_id"]);

    // Wire Relation frame under REPLICA IDENTITY FULL marks every column key = true.
    let wire_rel = Relation {
        id: 1001,
        namespace: "public".into(),
        name: "orders".into(),
        identity: b'f',
        columns: vec![
            Column {
                name: "tenant_id".into(),
                oid: 20,
                typmod: -1,
                key: true,
                id: 1,
                attnum: 0,
                initial_default: None,
            },
            Column {
                name: "id".into(),
                oid: 23,
                typmod: -1,
                key: true,
                id: 2,
                attnum: 0,
                initial_default: None,
            },
            Column {
                name: "amount".into(),
                oid: 20,
                typmod: -1,
                key: true,
                id: 3,
                attnum: 0,
                initial_default: None,
            },
        ],
        attnum_field_ids: Default::default(),
        relfilenode: None,
        pk_attnums: Vec::new(),
    };
    // Canonical PK preserves exact index key order (id=1, tenant_id=0) and excludes INCLUDE column
    // amount.
    assert_eq!(canonical_pk_indices(&wire_rel, &validated)?, vec![1, 0]);
    Ok(())
}

#[test]
fn source_equivalence_rejects_generated_columns_inheritance_and_bad_partitioning() -> Result<()> {
    // Generated-column PK rejected.
    let mut gen_pk = baseline_input();
    gen_pk.columns[1].attgenerated = "s".into();
    assert!(
        validate_source_equivalence(&gen_pk)
            .unwrap_err()
            .to_string()
            .contains("generated")
    );

    // Non-PK generated column also rejected (omitted from PG 14-17 pgoutput).
    let mut gen_non_pk = baseline_input();
    gen_non_pk.columns[2].attgenerated = "s".into();
    assert!(
        validate_source_equivalence(&gen_non_pk)
            .unwrap_err()
            .to_string()
            .contains("generated")
    );

    // Traditional pg_inherits parent or child rejected.
    let mut legacy_parent = baseline_input();
    legacy_parent.relation.legacy_inheritance_children = vec![5001];
    assert!(
        validate_source_equivalence(&legacy_parent)
            .unwrap_err()
            .to_string()
            .contains("pg_inherits")
    );

    let mut legacy_child = baseline_input();
    legacy_child.relation.legacy_inheritance_parents = vec![5000];
    assert!(validate_source_equivalence(&legacy_child).is_err());

    // Partitioned root with publish_via_partition_root = false rejected.
    let mut root_via_false = baseline_input();
    root_via_false.relation.relkind = 'p';
    root_via_false.relation.partition_topology = Some(PartitionTopology {
        max_depth: 1,
        leaf_oids: vec![1101, 1102],
        partition_topology_generation: 7,
        direct_partition_truncate_prohibited: true,
        uncontrolled_populated_attach_blocked: true,
    });
    root_via_false.publication.publish_via_partition_root = false;
    assert!(
        validate_source_equivalence(&root_via_false)
            .unwrap_err()
            .to_string()
            .contains("publish_via_partition_root")
    );

    // 3-level sub-partitioned hierarchy rejected outright.
    let mut multilevel = root_via_false.clone();
    multilevel.publication.publish_via_partition_root = true;
    multilevel
        .relation
        .partition_topology
        .as_mut()
        .unwrap()
        .max_depth = 3;
    assert!(
        validate_source_equivalence(&multilevel)
            .unwrap_err()
            .to_string()
            .contains("multilevel")
    );

    // Missing direct partition TRUNCATE prohibition rejected.
    let mut no_trunc_guard = root_via_false.clone();
    no_trunc_guard.publication.publish_via_partition_root = true;
    no_trunc_guard
        .relation
        .partition_topology
        .as_mut()
        .unwrap()
        .direct_partition_truncate_prohibited = false;
    assert!(validate_source_equivalence(&no_trunc_guard).is_err());

    // Missing populated ATTACH PARTITION guard rejected.
    let mut no_attach_guard = root_via_false.clone();
    no_attach_guard.publication.publish_via_partition_root = true;
    no_attach_guard
        .relation
        .partition_topology
        .as_mut()
        .unwrap()
        .uncontrolled_populated_attach_blocked = false;
    assert!(validate_source_equivalence(&no_attach_guard).is_err());

    // Valid single-level declarative partitioned root accepted with topology generation.
    let mut valid_part = root_via_false;
    valid_part.publication.publish_via_partition_root = true;
    let certified = validate_source_equivalence(&valid_part)?;
    assert!(certified.is_partitioned_root);
    assert_eq!(certified.partition_topology_generation, Some(7));
    assert_eq!(certified.leaf_oids, vec![1101, 1102]);
    Ok(())
}

#[test]
fn direct_partition_truncate_four_forms_and_populated_attach_rejected() -> Result<()> {
    let root = 1000;
    let leaves = [1001, 1002];
    let intermediate = [1050];

    // Form 1: truncating ALL leaves together without naming the root.
    assert!(
        validate_partition_truncate(root, &leaves, &intermediate, &[1001, 1002], false).is_err()
    );
    // Form 2: truncating the sole leaf of a single-leaf root without naming the root.
    assert!(validate_partition_truncate(root, &[1001], &[], &[1001], false).is_err());
    // Form 3: truncating an intermediate sub-partition without naming the root.
    assert!(validate_partition_truncate(root, &leaves, &intermediate, &[1050], false).is_err());
    // Form 4: cascading TRUNCATE affecting replicated leaf without naming the root.
    assert!(
        validate_partition_truncate(root, &leaves, &intermediate, &[9999, 1002], true).is_err()
    );

    // Root TRUNCATE maps cleanly to RootReset; unrelated relation is Unrelated.
    assert_eq!(
        validate_partition_truncate(root, &leaves, &intermediate, &[root, 1001, 1002], false)?,
        TruncateDisposition::RootReset
    );
    assert_eq!(
        validate_partition_truncate(root, &leaves, &intermediate, &[8888], false)?,
        TruncateDisposition::Unrelated
    );

    // Populated ATTACH PARTITION without rescan barrier rejected; allowed under rescan barrier.
    assert!(validate_partition_topology_transition(7, 8, &[1003], false).is_err());
    assert!(validate_partition_topology_transition(7, 8, &[], false).is_err());
    assert!(validate_partition_topology_transition(7, 8, &[1003], true).is_ok());
    assert!(validate_partition_topology_transition(7, 7, &[], false).is_ok());
    Ok(())
}

#[test]
fn publication_version_gating_pg14_vs_pg15_to_17_and_rls_parity() -> Result<()> {
    let pg14 = publication_coverage_sql(140012)?;
    assert!(pg14.contains("pg_publication_rel"));
    assert!(!pg14.contains("pg_publication_tables"));
    assert!(!pg14.contains("v.rowfilter"));

    for ver in [150008, 160004, 170001] {
        let sql = publication_coverage_sql(ver)?;
        assert!(sql.contains("pg_publication_tables"));
        assert!(sql.contains("v.rowfilter"));
        assert!(sql.contains("v.attnames"));
    }
    assert!(publication_coverage_sql(130015).is_err());
    assert!(publication_coverage_sql(180000).is_err());

    // RLS parity checks.
    let mut rls_bypass = baseline_input();
    rls_bypass.rls = RlsStatus {
        relrowsecurity: true,
        relforcerowsecurity: false,
        role_is_superuser: false,
        role_bypassrls: true,
        role_owns_table: false,
    };
    assert!(validate_source_equivalence(&rls_bypass).is_ok());

    let mut rls_forced = rls_bypass.clone();
    rls_forced.rls.relforcerowsecurity = true;
    assert!(validate_source_equivalence(&rls_forced).is_err());

    let mut rls_unprivileged = baseline_input();
    rls_unprivileged.rls.relrowsecurity = true;
    assert!(validate_source_equivalence(&rls_unprivileged).is_err());

    // Row filter and column list rejected.
    let mut filtered = baseline_input();
    filtered.publication.has_row_filter = true;
    assert!(validate_source_equivalence(&filtered).is_err());

    let mut col_list = baseline_input();
    col_list.publication.has_column_list = true;
    assert!(validate_source_equivalence(&col_list).is_err());
    Ok(())
}

#[test]
fn syncrep_parser_and_exclusion_reject_wildcard_potential_and_mismatches() -> Result<()> {
    let rows = vec![StatReplicationRow {
        pid: 4242,
        slot_name: Some("postberg_slot".into()),
        application_name: "postberg_writer".into(),
        sync_state: "async".into(),
    }];

    // Clean empty or disjoint standby sets pass.
    validate_syncrep_exclusion("", "postberg_writer", 4242, "postberg_slot", &rows)?;
    validate_syncrep_exclusion(
        "FIRST 1 (standby_a, \"standby, b\")",
        "postberg_writer",
        4242,
        "postberg_slot",
        &rows,
    )?;
    validate_syncrep_exclusion(
        "ANY 2 (\"replica \"\"1\"\"\", replica_2)",
        "postberg_writer",
        4242,
        "postberg_slot",
        &rows,
    )?;

    // Wildcard '*' in any form rejected.
    for wildcard in ["*", "FIRST 1 (*)", "ANY 2 (standby_a, *)"] {
        assert!(
            validate_syncrep_exclusion(wildcard, "postberg_writer", 4242, "postberg_slot", &rows)
                .is_err(),
            "expected rejection for {wildcard}"
        );
    }

    // Direct or quoted or case-insensitive match rejected.
    for matching in [
        "postberg_writer",
        "FIRST 1 (POSTBERG_WRITER, standby_a)",
        "ANY 1 (standby_a, \"postberg_writer\")",
    ] {
        assert!(
            validate_syncrep_exclusion(matching, "postberg_writer", 4242, "postberg_slot", &rows)
                .is_err(),
            "expected rejection for {matching}"
        );
    }

    // Quoted name with spaces & escaped quotes parsed and matched accurately.
    let quoted_spec = parse_synchronous_standby_names("ANY 1 (\"my \"\"app\"\"\", other)")?;
    assert!(quoted_spec.matches_application("my \"app\""));
    assert!(!quoted_spec.matches_application("postberg_writer"));

    // Reject sync, quorum, AND potential states even if synchronous_standby_names looks disjoint.
    for forbidden in ["sync", "quorum", "potential"] {
        let bad_rows = vec![StatReplicationRow {
            pid: 4242,
            slot_name: Some("postberg_slot".into()),
            application_name: "postberg_writer".into(),
            sync_state: forbidden.into(),
        }];
        assert!(
            validate_syncrep_exclusion("", "postberg_writer", 4242, "postberg_slot", &bad_rows)
                .is_err(),
            "expected rejection for sync_state={forbidden}"
        );
    }

    // Missing (pid, slot_name) match rejected.
    assert!(
        validate_syncrep_exclusion("", "postberg_writer", 9999, "postberg_slot", &rows).is_err()
    );
    assert!(validate_syncrep_exclusion("", "postberg_writer", 4242, "other_slot", &rows).is_err());

    // pg_logical_emit_message capability checks.
    assert!(validate_emit_message_capability(true, Some(100), true).is_ok());
    assert!(validate_emit_message_capability(false, Some(100), true).is_err());
    assert!(validate_emit_message_capability(true, Some(100), false).is_err());
    Ok(())
}

#[test]
fn pk_codec_v1_allowlist_rejects_bpchar_non_c_collation_desc_and_non_default_opclass() -> Result<()>
{
    // Reject bpchar (OID 1042) due to blank-padded order ('a ' < E'a\n') vs binary UTF-8 order.
    let bpchar_err = validate_pk_codec_v1(
        "UTF8",
        &[PkColumnCatalogInfo {
            name: "code".into(),
            type_oid: 1042,
            collation_name: Some("C".into()),
            collation_is_deterministic: true,
            is_default_btree_opclass: true,
            is_desc: false,
        }],
    )
    .unwrap_err();
    assert!(format!("{bpchar_err:?}").contains("bpchar"));

    // Reject en_US.utf8 collation on text/varchar; accept explicit COLLATE "C".
    let en_us = PkColumnCatalogInfo {
        name: "k".into(),
        type_oid: 25,
        collation_name: Some("en_US.utf8".into()),
        collation_is_deterministic: true,
        is_default_btree_opclass: true,
        is_desc: false,
    };
    assert!(validate_pk_codec_v1("UTF8", std::slice::from_ref(&en_us)).is_err());

    let mut c_col = en_us;
    c_col.collation_name = Some("C".into());
    assert!(validate_pk_codec_v1("UTF8", std::slice::from_ref(&c_col)).is_ok());

    // Reject non-UTF8 database encoding, DESC, non-default opclass, nondeterministic collation.
    assert!(validate_pk_codec_v1("LATIN1", std::slice::from_ref(&c_col)).is_err());

    let mut desc = c_col.clone();
    desc.is_desc = true;
    assert!(validate_pk_codec_v1("UTF8", &[desc]).is_err());

    let mut custom_opclass = c_col.clone();
    custom_opclass.is_default_btree_opclass = false;
    assert!(validate_pk_codec_v1("UTF8", &[custom_opclass]).is_err());

    let mut nondet = c_col;
    nondet.collation_is_deterministic = false;
    assert!(validate_pk_codec_v1("UTF8", &[nondet]).is_err());
    Ok(())
}

#[test]
fn pk_codec_v1_order_preservation_and_roundtrip_across_all_types() -> Result<()> {
    let all_types = vec![
        PkColumnSpec {
            name: "c_i2".into(),
            ty: PkColumnType::Int2,
        },
        PkColumnSpec {
            name: "c_i4".into(),
            ty: PkColumnType::Int4,
        },
        PkColumnSpec {
            name: "c_i8".into(),
            ty: PkColumnType::Int8,
        },
        PkColumnSpec {
            name: "c_uuid".into(),
            ty: PkColumnType::Uuid,
        },
        PkColumnSpec {
            name: "c_bytea".into(),
            ty: PkColumnType::Bytea,
        },
        PkColumnSpec {
            name: "c_date".into(),
            ty: PkColumnType::Date,
        },
        PkColumnSpec {
            name: "c_ts".into(),
            ty: PkColumnType::Timestamp,
        },
        PkColumnSpec {
            name: "c_tstz".into(),
            ty: PkColumnType::Timestamptz,
        },
        PkColumnSpec {
            name: "c_text".into(),
            ty: PkColumnType::Text,
        },
        PkColumnSpec {
            name: "c_varchar".into(),
            ty: PkColumnType::Varchar,
        },
    ];

    let sample_tuple = vec![
        PgValue::I16(-42),
        PgValue::I32(i32::MIN),
        PgValue::I64(i64::MAX),
        PgValue::Uuid([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]),
        PgValue::Bytes(vec![0x00, 0x01, 0x00, 0xFF, 0x00]),
        PgValue::Date(-10_000),
        PgValue::Timestamp(-123_456_789),
        PgValue::Timestamp(987_654_321),
        PgValue::Text("alpha".into()),
        PgValue::Text("beta".into()),
    ];
    let encoded = encode_pk_v1(&all_types, &sample_tuple)?;
    assert_eq!(decode_pk_v1(&all_types, &encoded)?, sample_tuple);

    // Reject Null / Unchanged PK components.
    assert!(encode_pk_v1(&all_types[0..1], &[PgValue::Null]).is_err());
    assert!(encode_pk_v1(&all_types[8..9], &[PgValue::Unchanged]).is_err());

    // Signed integer ordering across MIN, -1, 0, 1, MAX.
    let i8_spec = [PkColumnSpec {
        name: "k".into(),
        ty: PkColumnType::Int8,
    }];
    let ordered_i64 = [i64::MIN, -100, -1, 0, 1, 100, i64::MAX];
    let enc_i64: Vec<Vec<u8>> = ordered_i64
        .iter()
        .map(|&v| encode_pk_v1(&i8_spec, &[PgValue::I64(v)]))
        .collect::<Result<_>>()?;
    for w in enc_i64.windows(2) {
        assert!(w[0] < w[1], "expected strict signed order");
    }

    // Bytea ordering with embedded NUL bytes and prefixes.
    let bytea_spec = [PkColumnSpec {
        name: "b".into(),
        ty: PkColumnType::Bytea,
    }];
    let ordered_bytes: Vec<Vec<u8>> = vec![
        vec![],
        vec![0x00],
        vec![0x00, 0x00],
        vec![0x00, 0x01],
        vec![0x00, 0xFF],
        vec![0x01],
        vec![0x01, 0x00],
        vec![0x01, 0x00, 0x00],
        vec![0x01, 0x01],
    ];
    let enc_bytes: Vec<Vec<u8>> = ordered_bytes
        .iter()
        .map(|b| encode_pk_v1(&bytea_spec, &[PgValue::Bytes(b.clone())]))
        .collect::<Result<_>>()?;
    for w in enc_bytes.windows(2) {
        assert!(w[0] < w[1], "expected strict bytea order");
    }

    // Composite (text COLLATE "C", int4): matches binary UTF-8 order ('B' < 'a', "a\n" < "a ")
    // and never collides ("a","bc") with ("ab","c").
    let comp_spec = [
        PkColumnSpec {
            name: "s".into(),
            ty: PkColumnType::Text,
        },
        PkColumnSpec {
            name: "n".into(),
            ty: PkColumnType::Int4,
        },
    ];
    let ordered_comp = [
        ("", 0),
        ("B", 1),
        ("a", -1),
        ("a", 0),
        ("a\n", 0),
        ("a ", 0),
        ("ab", -5),
    ];
    let enc_comp: Vec<Vec<u8>> = ordered_comp
        .iter()
        .map(|&(s, n)| encode_pk_v1(&comp_spec, &[PgValue::Text(s.into()), PgValue::I32(n)]))
        .collect::<Result<_>>()?;
    for w in enc_comp.windows(2) {
        assert!(w[0] < w[1], "expected strict composite COLLATE \"C\" order");
    }
    Ok(())
}

#[test]
fn explain_validator_accepts_forward_index_scan_and_rejects_seq_scan_or_sort() -> Result<()> {
    let good_text = "\
Limit  (cost=0.43..12.50 rows=100 width=48)
  ->  Index Scan using orders_pkey on orders  (cost=0.43..1200.00 rows=10000 width=48)
        Index Cond: (k > 'abc'::text)";
    let plan = validate_explain_index_scan(good_text, Some("orders_pkey"))?;
    assert_eq!(plan.index_name, "orders_pkey");
    assert!(!plan.index_only);

    let good_json = r#"[{"Plan": {"Node Type": "Limit", "Plans": [{"Node Type": "Index Only Scan", "Scan Direction": "Forward", "Index Name": "orders_c_idx"}]}}]"#;
    let plan_json = validate_explain_index_scan(good_json, Some("orders_c_idx"))?;
    assert_eq!(plan_json.index_name, "orders_c_idx");
    assert!(plan_json.index_only);

    // Wrong index name rejected.
    assert!(validate_explain_index_scan(good_text, Some("other_idx")).is_err());

    // Seq Scan, Sort, Incremental Sort, Bitmap Heap Scan, and Backward scans all rejected.
    for bad in [
        "Limit\n  ->  Sort  (cost=10..20)\n        Sort Key: k\n        ->  Seq Scan on orders",
        "Limit\n  ->  Incremental Sort  (cost=10..20)\n        ->  Index Scan using orders_pkey on orders",
        "Bitmap Heap Scan on orders\n  ->  Bitmap Index Scan on orders_pkey",
        "Index Scan Backward using orders_pkey on orders",
        r#"[{"Plan": {"Node Type": "Index Scan", "Scan Direction": "Backward", "Index Name": "orders_pkey"}}]"#,
    ] {
        assert!(
            validate_explain_index_scan(bad, None).is_err(),
            "expected EXPLAIN rejection for: {bad}"
        );
    }
    Ok(())
}

struct MockFenceBackend {
    fence_xid: Xid8,
    xmin_steps: VecDeque<Xid8>,
    syncrep_steps: VecDeque<Result<()>>,
}

impl VisibilityFenceBackend for MockFenceBackend {
    async fn allocate_fence_xid(&mut self) -> Result<Xid8> {
        Ok(self.fence_xid)
    }
    async fn read_snapshot_xmin(&mut self) -> Result<Xid8> {
        Ok(self
            .xmin_steps
            .pop_front()
            .unwrap_or(Xid8(self.fence_xid.0)))
    }
    async fn check_syncrep(&mut self) -> Result<()> {
        self.syncrep_steps.pop_front().unwrap_or(Ok(()))
    }
}

#[test]
fn xid8_visibility_fence_handles_u32_wraparound_timeout_and_mid_fence_syncrep_promotion()
-> Result<()> {
    // Wraparound-free 64-bit xid8 > u32::MAX comparison.
    let pre_wrap = Xid8(u64::from(u32::MAX));
    let post_wrap = Xid8(u64::from(u32::MAX) + 1);
    let after_fence = Xid8(u64::from(u32::MAX) + 2);
    assert!(pre_wrap < post_wrap && post_wrap < after_fence);
    assert!(!post_wrap.is_fenced_by_xmin(pre_wrap));
    assert!(!post_wrap.is_fenced_by_xmin(post_wrap));
    assert!(post_wrap.is_fenced_by_xmin(after_fence));
    assert_eq!(Xid8::parse("4294967296")?, post_wrap);

    // Succeeds once snapshot_xmin advances strictly past fence_xid across u32::MAX.
    run_paused(async {
        let mut backend = MockFenceBackend {
            fence_xid: post_wrap,
            xmin_steps: VecDeque::from([pre_wrap, post_wrap, after_fence]),
            syncrep_steps: VecDeque::new(),
        };
        let receipt =
            run_xid8_visibility_fence(&mut backend, VisibilityFenceConfig::default()).await?;
        assert_eq!(receipt.fence_xid, post_wrap);
        assert_eq!(receipt.observed_xmin, after_fence);
        assert_eq!(receipt.polls, 3);
        Ok(())
    })?;

    // Mid-fence SyncRep promotion (potential -> sync) aborts immediately on poll 2.
    run_paused(async {
        let mut backend = MockFenceBackend {
            fence_xid: post_wrap,
            xmin_steps: VecDeque::from([pre_wrap, post_wrap, after_fence]),
            syncrep_steps: VecDeque::from([
                Ok(()), // pre-allocation
                Ok(()), // poll 1
                validate_syncrep_exclusion(
                    "FIRST 1 (postberg_writer)",
                    "postberg_writer",
                    42,
                    "slot_a",
                    &[StatReplicationRow {
                        pid: 42,
                        slot_name: Some("slot_a".into()),
                        application_name: "postberg_writer".into(),
                        sync_state: "sync".into(),
                    }],
                ),
            ]),
        };
        let err = run_xid8_visibility_fence(&mut backend, VisibilityFenceConfig::default())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("SyncRep"));
        Ok(())
    })?;

    // Fence times out cleanly at fence_timeout (5s) if xmin never passes fence_xid.
    run_paused(async {
        let mut backend = MockFenceBackend {
            fence_xid: post_wrap,
            xmin_steps: VecDeque::new(),
            syncrep_steps: VecDeque::new(),
        };
        let start = tokio::time::Instant::now();
        let err = run_xid8_visibility_fence(&mut backend, VisibilityFenceConfig::default())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("timed out"));
        assert!(start.elapsed() >= Duration::from_secs(5));
        Ok(())
    })?;
    Ok(())
}

#[test]
fn watermark_marker_codec_and_event_extraction() -> Result<()> {
    let low = WatermarkMarker {
        kind: WatermarkKind::Low,
        attempt_token: Uuid::new_v4(),
        table_binding_id: "1001:1".into(),
        backfill_gen: 3,
        chunk_index: 12,
    };
    let encoded = low.encode()?;
    assert_eq!(WatermarkMarker::decode(&encoded)?, low);

    let event = Event::Message {
        transactional: false,
        lsn: 0x10_000,
        prefix: WATERMARK_PREFIX.into(),
        data: encoded.clone(),
    };
    assert_eq!(extract_watermark_marker(&event)?, Some((0x10_000, low)));

    // Unrelated message prefix ignored.
    let idle = Event::Message {
        transactional: false,
        lsn: 0x10_010,
        prefix: "postberg.idle".into(),
        data: b"token".to_vec(),
    };
    assert_eq!(extract_watermark_marker(&idle)?, None);

    // Transactional postberg.wm rejected.
    let tx_wm = Event::Message {
        transactional: true,
        lsn: 0x10_020,
        prefix: WATERMARK_PREFIX.into(),
        data: encoded,
    };
    assert!(extract_watermark_marker(&tx_wm).is_err());
    Ok(())
}

#[test]
fn chunk_select_sql_window_high_jumbo_row_and_bootstrap_slot_helpers() -> Result<()> {
    let query = build_chunk_select_sql(&ChunkSelectSpec {
        schema: "public".into(),
        table: "events".into(),
        is_partitioned_root: false,
        all_columns: vec!["k".into(), "id".into(), "payload".into()],
        pk_columns: vec![
            PkColumnSpec {
                name: "k".into(),
                ty: PkColumnType::Text,
            },
            PkColumnSpec {
                name: "id".into(),
                ty: PkColumnType::Int8,
            },
        ],
        has_cursor: true,
        chunk_max_rows: 500,
        lock_timeout_ms: DEFAULT_CHUNK_LOCK_TIMEOUT_MS,
        statement_timeout_ms: DEFAULT_CHUNK_STATEMENT_TIMEOUT_MS,
    })?;
    assert!(query.setup_sql.contains("lock_timeout = '1000ms'"));
    assert!(query.setup_sql.contains("statement_timeout = '5000ms'"));
    assert!(query.select_sql.contains("FROM ONLY \"public\".\"events\""));
    assert!(
        query
            .select_sql
            .contains("WHERE (\"k\" COLLATE \"C\", \"id\") > ($1::text COLLATE \"C\", $2::bigint)")
    );
    assert!(
        query
            .select_sql
            .contains("ORDER BY \"k\" COLLATE \"C\" ASC, \"id\" ASC LIMIT 500")
    );
    assert!(query.explain_sql.starts_with("EXPLAIN (FORMAT TEXT) "));

    // Partitioned root omits ONLY.
    let root_query = build_chunk_select_sql(&ChunkSelectSpec {
        schema: "public".into(),
        table: "events_part".into(),
        is_partitioned_root: true,
        all_columns: vec!["id".into()],
        pk_columns: vec![PkColumnSpec {
            name: "id".into(),
            ty: PkColumnType::Int8,
        }],
        has_cursor: false,
        chunk_max_rows: 100,
        lock_timeout_ms: DEFAULT_CHUNK_LOCK_TIMEOUT_MS,
        statement_timeout_ms: DEFAULT_CHUNK_STATEMENT_TIMEOUT_MS,
    })?;
    assert!(!root_query.select_sql.contains("ONLY"));
    assert!(
        root_query
            .select_sql
            .contains("FROM \"public\".\"events_part\" ORDER BY")
    );

    // Jumbo row (> chunk_max_bytes) is always admitted as the first row; a second row triggers
    // byte_cap_truncated -> Finite(pk1), is_eof = false.
    let mut jumbo = ChunkRowCollector::new(10, 1024)?;
    assert!(jumbo.push(vec![1, 1], "jumbo_row", 4096)?);
    assert!(!jumbo.push(vec![1, 2], "next_row", 64)?);
    let (rows, outcome) = jumbo.finish()?;
    assert_eq!(rows, vec!["jumbo_row"]);
    assert!(outcome.byte_cap_truncated);
    assert!(!outcome.is_eof);
    assert_eq!(outcome.window_high, WindowHigh::Finite(vec![1, 1]));

    // Short final page (including jumbo sole row with no following row) -> is_eof = true,
    // PlusInfinity.
    let mut final_jumbo = ChunkRowCollector::new(10, 1024)?;
    assert!(final_jumbo.push(vec![1, 9], "last_jumbo", 4096)?);
    let (_, eof_outcome) = final_jumbo.finish()?;
    assert!(!eof_outcome.byte_cap_truncated);
    assert!(eof_outcome.is_eof);
    assert_eq!(eof_outcome.window_high, WindowHigh::PlusInfinity);

    // Empty final page -> is_eof = true, PlusInfinity.
    let empty: ChunkRowCollector<()> = ChunkRowCollector::new(10, 1024)?;
    let (empty_rows, empty_outcome) = empty.finish()?;
    assert!(empty_rows.is_empty());
    assert!(empty_outcome.is_eof);
    assert_eq!(empty_outcome.window_high, WindowHigh::PlusInfinity);

    // Temporary bootstrap slot SQL builders.
    assert_eq!(
        bootstrap_slot_create_command("postberg_boot_1")?,
        "CREATE_REPLICATION_SLOT postberg_boot_1 TEMPORARY LOGICAL pgoutput EXPORT_SNAPSHOT"
    );
    let import_sql = bootstrap_slot_import_snapshot_sql("00000003-0000001A-1", 1000)?;
    assert!(import_sql.contains("SET TRANSACTION SNAPSHOT '00000003-0000001A-1'"));
    assert!(bootstrap_slot_import_snapshot_sql("bad'; DROP TABLE x;--", 1000).is_err());
    assert_eq!(
        bootstrap_slot_drop_sql("postberg_boot_1")?,
        "SELECT pg_drop_replication_slot('postberg_boot_1')"
    );
    let start_cmd =
        bootstrap_slot_start_replication_command("postberg_boot_1", 0x1_0000_0042, "pub_a")?;
    assert!(start_cmd.contains("START_REPLICATION SLOT postberg_boot_1 LOGICAL 1/42"));
    Ok(())
}
