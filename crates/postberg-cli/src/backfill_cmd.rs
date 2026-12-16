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

//! Live PostgreSQL M2-D preflight and fenced online chunk backfill commands.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::env;
use std::sync::Arc;

use exn::OptionExt;
use exn::ResultExt;
use exn::ensure;
use postberg_engine::Coordinator;
use postberg_engine::Crash;
use postberg_engine::backfill::Attempt;
use postberg_engine::backfill::Backfill;
use postberg_engine::backfill::DurableCursor;
use postberg_engine::backfill::EncodedPkKey;
use postberg_engine::backfill::FullRow;
use postberg_engine::backfill::Lsn;
use postberg_engine::backfill::PartialCoverageDescriptor;
use postberg_engine::backfill::PublishedCut;
use postberg_engine::backfill::Signal;
use postberg_engine::checkpoint::Checkpoint;
use postberg_engine::cutover::PartialCoverage;
use postberg_pg::ChunkRowCollector;
use postberg_pg::ChunkSelectSpec;
use postberg_pg::Column;
use postberg_pg::DEFAULT_CHUNK_LOCK_TIMEOUT_MS;
use postberg_pg::DEFAULT_CHUNK_STATEMENT_TIMEOUT_MS;
use postberg_pg::PartitionTopology;
use postberg_pg::PgValue;
use postberg_pg::PgVisibilityFence;
use postberg_pg::PkColumnCatalogInfo;
use postberg_pg::PkColumnSpec;
use postberg_pg::PrimaryKeyIndexInfo;
use postberg_pg::PublicationCoverage;
use postberg_pg::Relation;
use postberg_pg::RelationScope;
use postberg_pg::ReplicaIdentity;
use postberg_pg::RlsStatus;
use postberg_pg::Source;
use postberg_pg::SourceEquivalenceInput;
use postberg_pg::StatReplicationRow;
use postberg_pg::TableColumnMeta;
use postberg_pg::ValidatedSourceTable;
use postberg_pg::VisibilityFenceConfig;
use postberg_pg::WatermarkKind;
use postberg_pg::WatermarkMarker;
use postberg_pg::WindowHigh as PgWindowHigh;
use postberg_pg::build_chunk_select_sql;
use postberg_pg::decode_pk_v1;
use postberg_pg::emit_watermark_marker;
use postberg_pg::encode_pk_v1;
use postberg_pg::publication_coverage_sql;
use postberg_pg::quote_ident;
use postberg_pg::run_xid8_visibility_fence;
use postberg_pg::validate_pk_codec_v1;
use postberg_pg::validate_source_equivalence;
use postberg_pg::validate_syncrep_config_exclusion;
use postberg_pg::validate_syncrep_exclusion;
use postberg_pg::verify_chunk_index_scan;
use postberg_pg::verify_emit_message_privilege;
use uuid::Uuid;

use crate::Config;
use crate::error::CliError;
use crate::error::Result;
use crate::error::failure;
use crate::error::from_exn;
use crate::error::to_engine;

pub struct LiveTablePreflight {
    pub validated: ValidatedSourceTable,
    pub pk_specs: Vec<PkColumnSpec>,
    pub all_columns: Vec<TableColumnMeta>,
    pub pk_index_name: String,
    pub server_version_num: i32,
}

/// Inspect a live PostgreSQL table against RFC-0002 §5.1–§5.2 preflight rules.
pub async fn live_preflight(
    client: &tokio_postgres::Client,
    source: &Source,
    table: &str,
    application_name: &str,
) -> Result<LiveTablePreflight> {
    let srv = client
        .query_one(
            "SELECT current_setting('server_version_num')::int4, \
             pg_is_in_recovery(), \
             pg_encoding_to_char(d.encoding), \
             current_setting('synchronous_standby_names'), \
             pg_backend_pid() \
             FROM pg_database d WHERE d.datname = current_database()",
            &[],
        )
        .await
        .map_err(failure)?;
    let server_version_num: i32 = srv.try_get(0).map_err(failure)?;
    let is_in_recovery: bool = srv.try_get(1).map_err(failure)?;
    let database_encoding: String = srv.try_get(2).map_err(failure)?;
    let syncrep_names: String = srv.try_get(3).map_err(failure)?;
    let backend_pid: i32 = srv.try_get(4).map_err(failure)?;

    let rep_rows = client
        .query(
            "SELECT r.pid, s.slot_name, r.application_name, r.sync_state \
             FROM pg_stat_replication r \
             LEFT JOIN pg_replication_slots s ON s.active_pid = r.pid",
            &[],
        )
        .await
        .map_err(failure)?;
    let stat_rows: Vec<StatReplicationRow> = rep_rows
        .into_iter()
        .map(|row| {
            Ok(StatReplicationRow {
                pid: row.try_get(0).map_err(failure)?,
                slot_name: row.try_get(1).map_err(failure)?,
                application_name: row.try_get(2).map_err(failure)?,
                sync_state: row.try_get(3).map_err(failure)?,
            })
        })
        .collect::<Result<_>>()?;
    let active_walsender_pid = stat_rows
        .iter()
        .find(|r| r.slot_name.as_deref() == Some(source.slot.as_str()))
        .map(|r| r.pid);
    if let Some(ws_pid) = active_walsender_pid {
        validate_syncrep_exclusion(
            &syncrep_names,
            application_name,
            ws_pid,
            &source.slot,
            &stat_rows,
        )
        .map_err(from_exn)?;
    } else {
        validate_syncrep_config_exclusion(
            &syncrep_names,
            application_name,
            &source.slot,
            &stat_rows,
        )
        .map_err(from_exn)?;
    }
    let _ = backend_pid;
    verify_emit_message_privilege(client)
        .await
        .map_err(from_exn)?;

    let rel_row = client
        .query_one(
            "SELECT c.oid, c.relkind::text, c.relispartition, c.relreplident::text, \
             c.relrowsecurity, c.relforcerowsecurity, \
             r.rolsuper, r.rolbypassrls, (c.relowner = r.oid) \
             FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             JOIN pg_roles r ON r.rolname = current_user \
             WHERE n.nspname = $1 AND c.relname = $2",
            &[&source.namespace, &table],
        )
        .await
        .or_raise(|| {
            CliError::new(format!(
                "missing source table {}.{}",
                source.namespace, table
            ))
        })?;
    let relid: u32 = rel_row.try_get(0).map_err(failure)?;
    let relkind_str: String = rel_row.try_get(1).map_err(failure)?;
    let relkind = relkind_str
        .chars()
        .next()
        .ok_or_raise(|| CliError::new("empty pg_class.relkind"))?;
    let relispartition: bool = rel_row.try_get(2).map_err(failure)?;
    let replident_str: String = rel_row.try_get(3).map_err(failure)?;
    let rls = RlsStatus {
        relrowsecurity: rel_row.try_get(4).map_err(failure)?,
        relforcerowsecurity: rel_row.try_get(5).map_err(failure)?,
        role_is_superuser: rel_row.try_get(6).map_err(failure)?,
        role_bypassrls: rel_row.try_get(7).map_err(failure)?,
        role_owns_table: rel_row.try_get(8).map_err(failure)?,
    };

    let replica_identity = match replident_str.as_str() {
        "d" => ReplicaIdentity::Default,
        "f" => ReplicaIdentity::Full,
        "n" => ReplicaIdentity::Nothing,
        "i" => {
            let idx_oid: u32 = client
                .query_one(
                    "SELECT indexrelid FROM pg_index WHERE indrelid = $1 AND indisreplident",
                    &[&relid],
                )
                .await
                .map_err(failure)?
                .try_get(0)
                .map_err(failure)?;
            ReplicaIdentity::Index { index_oid: idx_oid }
        }
        other => exn::bail!(CliError::new(format!(
            "unsupported pg_class.relreplident '{other}'"
        ))),
    };

    // Detect legacy non-partitioned inheritance parents and children.
    let legacy_parents: Vec<u32> = client
        .query(
            "SELECT i.inhparent FROM pg_inherits i \
             JOIN pg_class p ON p.oid = i.inhparent \
             WHERE i.inhrelid = $1 AND p.relkind <> 'p'",
            &[&relid],
        )
        .await
        .map_err(failure)?
        .into_iter()
        .map(|r| r.try_get(0).map_err(failure))
        .collect::<Result<_>>()?;
    let legacy_children: Vec<u32> = client
        .query(
            "SELECT i.inhrelid FROM pg_inherits i \
             JOIN pg_class c ON c.oid = i.inhrelid \
             WHERE i.inhparent = $1 AND NOT c.relispartition",
            &[&relid],
        )
        .await
        .map_err(failure)?
        .into_iter()
        .map(|r| r.try_get(0).map_err(failure))
        .collect::<Result<_>>()?;

    let partition_topology = if relkind == 'p' {
        let part_rows = client
            .query(
                "WITH RECURSIVE tree AS ( \
                   SELECT inhrelid AS oid, 1::int4 AS depth \
                   FROM pg_inherits WHERE inhparent = $1 \
                   UNION ALL \
                   SELECT i.inhrelid, t.depth + 1 \
                   FROM pg_inherits i JOIN tree t ON i.inhparent = t.oid \
                 ) \
                 SELECT oid, depth FROM tree ORDER BY oid",
                &[&relid],
            )
            .await
            .map_err(failure)?;
        let mut max_depth = 0u32;
        let mut leaf_oids = Vec::new();
        for r in part_rows {
            let oid: u32 = r.try_get(0).map_err(failure)?;
            let depth: i32 = r.try_get(1).map_err(failure)?;
            max_depth = max_depth.max(u32::try_from(depth).map_err(failure)?);
            if depth == 1 {
                leaf_oids.push(oid);
            }
        }
        Some(PartitionTopology {
            max_depth,
            leaf_oids,
            partition_topology_generation: 1,
            direct_partition_truncate_prohibited: false,
            uncontrolled_populated_attach_blocked: false,
        })
    } else {
        None
    };

    let pk_row = client
        .query_opt(
            "SELECT i.indexrelid, ic.relname, i.indisprimary, i.indisvalid, i.indisunique, \
             i.indimmediate, COALESCE(con.condeferrable, false), \
             i.indnkeyatts::int4, i.indkey::int2[] \
             FROM pg_index i \
             JOIN pg_class ic ON ic.oid = i.indexrelid \
             LEFT JOIN pg_constraint con ON con.conindid = i.indexrelid AND con.contype = 'p' \
             WHERE i.indrelid = $1 AND i.indisprimary",
            &[&relid],
        )
        .await
        .map_err(failure)?;
    let (primary_key, pk_index_name) = match pk_row {
        Some(r) => {
            let index_oid: u32 = r.try_get(0).map_err(failure)?;
            let index_name: String = r.try_get(1).map_err(failure)?;
            let indnkeyatts =
                usize::try_from(r.try_get::<_, i32>(7).map_err(failure)?).map_err(failure)?;
            let indkey: Vec<i16> = r.try_get(8).map_err(failure)?;
            (
                Some(PrimaryKeyIndexInfo {
                    index_oid,
                    indisprimary: r.try_get(2).map_err(failure)?,
                    indisvalid: r.try_get(3).map_err(failure)?,
                    indisunique: r.try_get(4).map_err(failure)?,
                    indimmediate: r.try_get(5).map_err(failure)?,
                    condeferrable: r.try_get(6).map_err(failure)?,
                    indnkeyatts,
                    indkey,
                }),
                index_name,
            )
        }
        None => (None, String::new()),
    };

    let col_rows = client
        .query(
            "SELECT a.attnum, a.attname, a.atttypid, a.atttypmod, a.attgenerated::text, \
             (a.attstorage <> 'p') \
             FROM pg_attribute a \
             WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped \
             ORDER BY a.attnum",
            &[&relid],
        )
        .await
        .map_err(failure)?;
    let columns: Vec<TableColumnMeta> = col_rows
        .into_iter()
        .map(|r| {
            Ok(TableColumnMeta {
                attnum: r.try_get(0).map_err(failure)?,
                name: r.try_get(1).map_err(failure)?,
                type_oid: r.try_get(2).map_err(failure)?,
                typmod: r.try_get(3).map_err(failure)?,
                attgenerated: r.try_get(4).map_err(failure)?,
                toast_eligible: r.try_get(5).map_err(failure)?,
            })
        })
        .collect::<Result<_>>()?;

    let pub_sql = publication_coverage_sql(server_version_num).map_err(from_exn)?;
    let pub_row = client
        .query_opt(pub_sql, &[&source.publication, &source.namespace, &table])
        .await
        .map_err(failure)?
        .ok_or_raise(|| {
            CliError::new(format!(
                "table {}.{} not covered by publication {}",
                source.namespace, table, source.publication
            ))
        })?;
    let publication = PublicationCoverage {
        pubinsert: pub_row.try_get(0).map_err(failure)?,
        pubupdate: pub_row.try_get(1).map_err(failure)?,
        pubdelete: pub_row.try_get(2).map_err(failure)?,
        pubtruncate: pub_row.try_get(3).map_err(failure)?,
        publish_via_partition_root: pub_row.try_get(4).map_err(failure)?,
        has_row_filter: pub_row.try_get(5).map_err(failure)?,
        has_column_list: pub_row.try_get(6).map_err(failure)?,
        explicit_or_all_tables: pub_row.try_get(7).map_err(failure)?,
    };

    let validated = validate_source_equivalence(&SourceEquivalenceInput {
        server_version_num,
        is_in_recovery,
        database_encoding: database_encoding.clone(),
        relation: RelationScope {
            relid,
            relkind,
            relispartition,
            legacy_inheritance_parents: legacy_parents,
            legacy_inheritance_children: legacy_children,
            partition_topology,
        },
        replica_identity,
        primary_key,
        columns: columns.clone(),
        publication,
        rls,
        allow_online_pk_updates: false,
    })
    .map_err(from_exn)?;

    // Inspect PK index opclass, collation, and sort direction for `pk_codec_version = 1`.
    // Note: PostgreSQL `int2vector`/`oidvector` keep a 0-based lower bound even after casting to
    // arrays, so parallel `unnest(...) WITH ORDINALITY` (always 1-based) is used to stay
    // lower-bound-agnostic while excluding `INCLUDE` columns via `k.ord <= i.indnkeyatts`.
    let pk_meta_rows = client
        .query(
            "SELECT k.ord::int4, a.attname, a.atttypid, \
             COALESCE(col.collname, ''), COALESCE(col.collisdeterministic, true), \
             (opc.opcdefault AND am.amname = 'btree'), (COALESCE(k.indopt, 0) & 1) <> 0 \
             FROM pg_index i \
             JOIN LATERAL unnest( \
                 i.indkey::int2[], \
                 i.indclass::oid[], \
                 i.indcollation::oid[], \
                 i.indoption::int2[] \
             ) WITH ORDINALITY AS k(attnum, opclass_oid, coll_oid, indopt, ord) ON true \
             JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
             JOIN pg_opclass opc ON opc.oid = k.opclass_oid \
             JOIN pg_am am ON am.oid = opc.opcmethod \
             LEFT JOIN pg_collation col ON col.oid = k.coll_oid \
             WHERE i.indexrelid = $1 AND k.ord <= i.indnkeyatts \
             ORDER BY k.ord",
            &[&validated.pk_index_oid],
        )
        .await
        .map_err(failure)?;
    let pk_catalog: Vec<PkColumnCatalogInfo> = pk_meta_rows
        .into_iter()
        .map(|r| {
            let coll: String = r.try_get(3).map_err(failure)?;
            Ok(PkColumnCatalogInfo {
                name: r.try_get(1).map_err(failure)?,
                type_oid: r.try_get(2).map_err(failure)?,
                collation_name: if coll.is_empty() { None } else { Some(coll) },
                collation_is_deterministic: r.try_get(4).map_err(failure)?,
                is_default_btree_opclass: r.try_get(5).map_err(failure)?,
                is_desc: r.try_get(6).map_err(failure)?,
            })
        })
        .collect::<Result<_>>()?;
    let pk_specs = validate_pk_codec_v1(&database_encoding, &pk_catalog).map_err(from_exn)?;

    Ok(LiveTablePreflight {
        validated,
        pk_specs,
        all_columns: columns,
        pk_index_name,
        server_version_num,
    })
}

/// Run `postberg preflight --config FILE`: validates every configured table on live PostgreSQL,
/// verifies `xid8` visibility fence and `postberg.wm` emission, and prints a summary.
pub fn run_preflight(config: Config) -> Result<()> {
    let source = config
        .source
        .as_ref()
        .ok_or_raise(|| CliError::new("missing [source]"))?;
    let tables = source.table_names().map_err(from_exn)?;
    let password = env::var("PGPASSWORD").unwrap_or_default();
    let rt = tokio::runtime::Runtime::new().map_err(failure)?;
    rt.block_on(async {
        let client = source.connect_sql(&password).await.map_err(from_exn)?;
        for table in &tables {
            let info = live_preflight(&client, source, table, "postberg").await?;
            let chunk_spec = ChunkSelectSpec {
                schema: source.namespace.clone(),
                table: table.clone(),
                is_partitioned_root: info.validated.is_partitioned_root,
                all_columns: info.all_columns.iter().map(|c| c.name.clone()).collect(),
                pk_columns: info.pk_specs.clone(),
                has_cursor: false,
                chunk_max_rows: 1000,
                lock_timeout_ms: DEFAULT_CHUNK_LOCK_TIMEOUT_MS,
                statement_timeout_ms: DEFAULT_CHUNK_STATEMENT_TIMEOUT_MS,
            };
            let chunk_query = build_chunk_select_sql(&chunk_spec).map_err(from_exn)?;
            // Disable Seq Scan strictly for the EXPLAIN capability probe so small tables still
            // verify that a forward Index Scan exists without Sort (incompatible collations still
            // produce a Sort node and fail closed).
            client
                .batch_execute("BEGIN READ ONLY; SET LOCAL enable_seqscan = off;")
                .await
                .map_err(failure)?;
            let plan =
                verify_chunk_index_scan(&client, &chunk_query, &[], Some(&info.pk_index_name))
                    .await;
            let _ = client.batch_execute("ROLLBACK").await;
            let plan = plan.map_err(from_exn)?;
            let mut fence_backend = PgVisibilityFence {
                client: &client,
                application_name: "postberg".into(),
                expected_pid: None,
                expected_slot_name: source.slot.clone(),
            };
            let receipt =
                run_xid8_visibility_fence(&mut fence_backend, VisibilityFenceConfig::default())
                    .await
                    .map_err(from_exn)?;
            let probe = WatermarkMarker {
                kind: WatermarkKind::Low,
                attempt_token: Uuid::new_v4(),
                table_binding_id: format!("{}:preflight", info.validated.relid),
                backfill_gen: 0,
                chunk_index: 0,
            };
            let wm_lsn = emit_watermark_marker(&client, &probe)
                .await
                .map_err(from_exn)?;
            println!(
                "preflight ok: table={}.{} pg={} pk_codec=1 index={} index_only={} xid8_fence={} wm_lsn={}",
                source.namespace,
                table,
                info.server_version_num,
                plan.index_name,
                plan.index_only,
                receipt.fence_xid.0,
                wm_lsn
            );
        }
        Ok(())
    })
}

fn pg_row_to_text_values(
    row: &tokio_postgres::Row,
    cols: &[TableColumnMeta],
) -> Result<Vec<PgValue>> {
    let mut out = Vec::with_capacity(cols.len());
    for (idx, col) in cols.iter().enumerate() {
        let val = match col.type_oid {
            16 => row
                .try_get::<_, Option<bool>>(idx)
                .map_err(failure)?
                .map_or(PgValue::Null, PgValue::Bool),
            21 => row
                .try_get::<_, Option<i16>>(idx)
                .map_err(failure)?
                .map_or(PgValue::Null, PgValue::I16),
            23 => row
                .try_get::<_, Option<i32>>(idx)
                .map_err(failure)?
                .map_or(PgValue::Null, PgValue::I32),
            20 => row
                .try_get::<_, Option<i64>>(idx)
                .map_err(failure)?
                .map_or(PgValue::Null, PgValue::I64),
            700 => row
                .try_get::<_, Option<f32>>(idx)
                .map_err(failure)?
                .map_or(PgValue::Null, PgValue::F32),
            701 => row
                .try_get::<_, Option<f64>>(idx)
                .map_err(failure)?
                .map_or(PgValue::Null, PgValue::F64),
            17 => row
                .try_get::<_, Option<Vec<u8>>>(idx)
                .map_err(failure)?
                .map_or(PgValue::Null, PgValue::Bytes),
            25 | 1043 => row
                .try_get::<_, Option<String>>(idx)
                .map_err(failure)?
                .map_or(PgValue::Null, PgValue::Text),
            _ => {
                // Fallback via text representation for additional types.
                row.try_get::<_, Option<String>>(idx)
                    .map_err(failure)?
                    .map_or(PgValue::Null, PgValue::Text)
            }
        };
        out.push(val);
    }
    Ok(out)
}

fn build_cursor_literal_sql(
    spec: &ChunkSelectSpec,
    cursor_values: Option<&[PgValue]>,
) -> Result<String> {
    let Some(vals) = cursor_values else {
        return Ok(build_chunk_select_sql(spec).map_err(from_exn)?.select_sql);
    };
    ensure!(
        vals.len() == spec.pk_columns.len(),
        CliError::new("cursor column count mismatch")
    );
    let literals: Vec<String> = vals
        .iter()
        .map(|val| match val {
            PgValue::I16(v) => Ok(v.to_string()),
            PgValue::I32(v) => Ok(v.to_string()),
            PgValue::I64(v) => Ok(v.to_string()),
            PgValue::Text(s) => Ok(format!("'{}'", s.replace('\'', "''"))),
            PgValue::Bytes(b) => Ok(format!("'\\x{}'", hex::encode(b))),
            PgValue::Uuid(u) => Ok(format!("'{}'", Uuid::from_bytes(*u))),
            other => exn::bail!(CliError::new(format!(
                "unsupported backfill cursor PK value {other:?}"
            ))),
        })
        .collect::<Result<_>>()?;
    let template = build_chunk_select_sql(&ChunkSelectSpec {
        has_cursor: true,
        ..spec.clone()
    })
    .map_err(from_exn)?
    .select_sql;
    let mut sql = String::with_capacity(template.len() + 64);
    let mut in_ident = false;
    let mut chars = template.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '"' {
            in_ident = !in_ident;
            sql.push(ch);
            continue;
        }
        if !in_ident && ch == '$' && chars.peek().is_some_and(char::is_ascii_digit) {
            let mut digits = String::new();
            while let Some(&d) = chars.peek() {
                if d.is_ascii_digit() {
                    digits.push(d);
                    chars.next();
                } else {
                    break;
                }
            }
            let idx = digits
                .parse::<usize>()
                .ok()
                .and_then(|n| n.checked_sub(1))
                .and_then(|i| literals.get(i))
                .ok_or_raise(|| CliError::new(format!("unexpected SQL placeholder ${digits}")))?;
            sql.push_str(idx);
        } else {
            sql.push(ch);
        }
    }
    Ok(sql)
}

fn relation_from_preflight(source: &Source, table: &str, info: &LiveTablePreflight) -> Relation {
    let pk_names: BTreeSet<&str> = info.pk_specs.iter().map(|pk| pk.name.as_str()).collect();
    Relation {
        id: info.validated.relid,
        namespace: source.namespace.clone(),
        name: table.to_owned(),
        identity: b'd',
        columns: info
            .all_columns
            .iter()
            .enumerate()
            .map(|(idx, col)| Column {
                id: idx as i32 + 1,
                name: col.name.clone(),
                oid: col.type_oid,
                typmod: col.typmod,
                key: pk_names.contains(col.name.as_str()),
            })
            .collect(),
    }
}

/// Materialize a reconciled backfill chunk into the target Iceberg table and
/// persist its durable [`PartialCoverage`] cutover state when managed by a
/// [`Checkpoint`]. Only keys strictly greater than `previous_committed_pk` are
/// appended so multi-chunk backfills never rewrite already-published prefixes.
pub fn publish_backfill_chunk(
    coordinator: &mut Coordinator,
    checkpoint: Option<&Arc<Checkpoint>>,
    binding_key: &str,
    previous_committed_pk: Option<&EncodedPkKey>,
    cut: &PublishedCut,
    rows: &BTreeMap<EncodedPkKey, FullRow>,
) -> Result<PartialCoverage> {
    let mut target_lsn = cut.0.committed_cut_lsn.0;
    if target_lsn <= coordinator.acknowledged() {
        target_lsn = coordinator.acknowledged().saturating_add(1);
    }
    let mut inserted = 0usize;
    let range = match previous_committed_pk {
        Some(prev) => (std::ops::Bound::Excluded(prev), std::ops::Bound::Unbounded),
        None => (std::ops::Bound::Unbounded, std::ops::Bound::Unbounded),
    };
    for (_, full) in rows.range::<EncodedPkKey, _>(range) {
        coordinator.insert(full.values.clone()).map_err(from_exn)?;
        inserted += 1;
    }
    if inserted > 0 || coordinator.state().id == 0 {
        coordinator
            .flush(target_lsn, Crash::None)
            .map_err(from_exn)?;
    }
    let cov = PartialCoverage::from(cut.0.clone());
    if let Some(cp) = checkpoint
        && let Some(prior) = cp.table(binding_key)
    {
        cp.record_coverage(prior, cov.clone()).map_err(from_exn)?;
    }
    Ok(cov)
}

/// Run `postberg backfill --config FILE`: executes live MVCC `xid8`-fenced chunk scans with
/// `postberg.wm` LOW/HIGH markers, routing chunks through `postberg_engine::backfill::Backfill`
/// and committing each reconciled chunk into the destination Iceberg table.
pub fn run_backfill(config: Config, chunk_max_rows: usize, chunk_max_bytes: usize) -> Result<()> {
    let _lock = config.writer_lock()?;
    let spool_dir = config
        .spool_dir
        .clone()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_raise(|| CliError::new("backfill requires explicit spool_dir"))?;
    std::fs::create_dir_all(&spool_dir).map_err(failure)?;
    let _ = postberg_engine::sweep_stale_spool_dirs(&spool_dir).map_err(from_exn)?;
    let source = config
        .source
        .as_ref()
        .ok_or_raise(|| CliError::new("missing [source]"))?;
    let tables = source.table_names().map_err(from_exn)?;
    let destinations = config.destinations()?;
    let index_budget = config.index_budget(destinations.len())?;
    let version = config.version();
    let spill_pool = postberg_engine::SpillPool::new(&spool_dir).map_err(from_exn)?;
    let store = config.protected_store()?;
    let password = env::var("PGPASSWORD").unwrap_or_default();
    let rt = tokio::runtime::Runtime::new().map_err(failure)?;
    rt.block_on(async {
        let managed = if Checkpoint::exists(&*store).map_err(from_exn)? {
            let mut source_credits = postberg_engine::Credits::default();
            let (_, lineage) =
                crate::connect_source(source, &password, config.wire_limit(), &mut source_credits)
                    .await?;
            let (mut slot, observation) = crate::live_slot(source, lineage)?;
            ensure!(
                Checkpoint::verify_slot(&*store, observation.as_ref(), &mut slot)
                    .map_err(from_exn)?,
                CliError::new("lost checkpoint")
            );
            let epoch = config.checkpoint_epoch(&*store)?;
            let cp = config.acquire(store, &slot, epoch, &destinations, observation.as_ref())?;
            Some((cp, slot))
        } else {
            None
        };
        let client = source.connect_sql(&password).await.map_err(from_exn)?;
        for table in &tables {
            let info = live_preflight(&client, source, table, "postberg").await?;
            let rel = relation_from_preflight(source, table, &info);
            let dest = destinations
                .iter()
                .find(|d| d.name.as_deref() == Some(table.as_str()))
                .or_else(|| (destinations.len() == 1).then(|| &destinations[0]))
                .ok_or_raise(|| CliError::new(format!("missing destination for table {table}")))?;
            let index = dest.index(index_budget)?;
            let mut coordinator = if let Some((cp, slot)) = &managed {
                if slot.tables.contains_key(table) {
                    let binding = config.binding(slot, table)?;
                    Coordinator::open_managed_with_spool(
                        dest.catalog.clone(),
                        index,
                        Some(rel),
                        &slot.slot_name,
                        version,
                        cp.clone(),
                        binding,
                        Some((spill_pool.clone(), config.spool_threshold())),
                    )
                    .map_err(from_exn)?
                } else {
                    let mut c = Coordinator::open(
                        dest.catalog.clone(),
                        index,
                        Some(rel),
                        &source.slot,
                        version,
                    )
                    .map_err(from_exn)?;
                    c.use_spill_pool(spill_pool.clone(), config.spool_threshold());
                    c
                }
            } else {
                let mut c = Coordinator::open(
                    dest.catalog.clone(),
                    index,
                    Some(rel),
                    &source.slot,
                    version,
                )
                .map_err(from_exn)?;
                c.use_spill_pool(spill_pool.clone(), config.spool_threshold());
                c
            };
            let pk_positions: Vec<usize> = info
                .pk_specs
                .iter()
                .map(|pk| {
                    info.all_columns
                        .iter()
                        .position(|c| c.name == pk.name)
                        .ok_or_raise(|| CliError::new(format!("PK column {} missing", pk.name)))
                })
                .collect::<Result<_>>()?;
            let binding_id = coordinator.binding_id();
            let checkpoint_ref = coordinator.checkpoint();
            let existing_cov = checkpoint_ref
                .as_ref()
                .and_then(|cp| cp.table(&binding_id))
                .and_then(|t| t.partial_coverage);
            let initial_descriptor = existing_cov
                .as_ref()
                .map(|c| PartialCoverageDescriptor::from(c.clone()))
                .unwrap_or(PartialCoverageDescriptor {
                    committed_pk: None,
                    committed_cut_lsn: Lsn(0),
                    mandatory_future_scan_obligation: true,
                    reset_generation: 1,
                    membership_epoch: 1,
                    complete: false,
                });
            let mut cursor_values: Option<Vec<PgValue>> = match &initial_descriptor.committed_pk {
                Some(pk) => Some(decode_pk_v1(&info.pk_specs, &pk.0).map_err(from_exn)?),
                None => None,
            };
            let mut bf = Backfill::recover(DurableCursor(initial_descriptor), BTreeMap::new())
                .map_err(from_exn)?;
            let mut chunk_index = 0u64;
            let mut total_rows = 0usize;
            let encode = |row: &[PgValue]| -> postberg_engine::Result<EncodedPkKey> {
                let pk_vals: Vec<PgValue> = pk_positions.iter().map(|&p| row[p].clone()).collect();
                Ok(EncodedPkKey(
                    encode_pk_v1(&info.pk_specs, &pk_vals).map_err(to_engine)?,
                ))
            };

            loop {
                let mut attempt = Attempt::register(
                    binding_id.clone(),
                    1,
                    chunk_index,
                    bf.working.clone(),
                    &spool_dir,
                    chunk_max_bytes,
                )
                .map_err(from_exn)?;
                let attempt_id = attempt.id.clone();

                let low_marker = WatermarkMarker {
                    kind: WatermarkKind::Low,
                    attempt_token: attempt_id.token,
                    table_binding_id: binding_id.clone(),
                    backfill_gen: 1,
                    chunk_index,
                };
                let low_lsn = emit_watermark_marker(&client, &low_marker)
                    .await
                    .map_err(from_exn)?;
                ensure!(
                    attempt.signal(&attempt_id, Signal::Low(Lsn(low_lsn))),
                    CliError::new("failed to register LOW signal")
                );

                let mut fence_backend = PgVisibilityFence {
                    client: &client,
                    application_name: "postberg".into(),
                    expected_pid: None,
                    expected_slot_name: source.slot.clone(),
                };
                let _receipt =
                    run_xid8_visibility_fence(&mut fence_backend, VisibilityFenceConfig::default())
                        .await
                        .map_err(from_exn)?;

                let chunk_spec = ChunkSelectSpec {
                    schema: source.namespace.clone(),
                    table: table.clone(),
                    is_partitioned_root: info.validated.is_partitioned_root,
                    all_columns: info.all_columns.iter().map(|c| c.name.clone()).collect(),
                    pk_columns: info.pk_specs.clone(),
                    has_cursor: cursor_values.is_some(),
                    chunk_max_rows,
                    lock_timeout_ms: DEFAULT_CHUNK_LOCK_TIMEOUT_MS,
                    statement_timeout_ms: DEFAULT_CHUNK_STATEMENT_TIMEOUT_MS,
                };
                let query_meta = build_chunk_select_sql(&chunk_spec).map_err(from_exn)?;
                let select_sql = build_cursor_literal_sql(&chunk_spec, cursor_values.as_deref())?;

                client
                    .batch_execute("BEGIN READ ONLY")
                    .await
                    .map_err(failure)?;
                let sql_result = async {
                    client
                        .batch_execute(&query_meta.setup_sql)
                        .await
                        .map_err(failure)?;
                    let rows = client.query(&select_sql, &[]).await.map_err(failure)?;
                    Ok::<_, exn::Exn<CliError>>(rows)
                }
                .await;
                let pg_rows = match sql_result {
                    Ok(rows) => {
                        client.batch_execute("COMMIT").await.map_err(failure)?;
                        rows
                    }
                    Err(err) => {
                        let _ = client.batch_execute("ROLLBACK").await;
                        return Err(err);
                    }
                };

                let mut collector =
                    ChunkRowCollector::new(chunk_max_rows, chunk_max_bytes).map_err(from_exn)?;
                for row in &pg_rows {
                    let vals = pg_row_to_text_values(row, &info.all_columns)?;
                    let pk_vals: Vec<PgValue> =
                        pk_positions.iter().map(|&p| vals[p].clone()).collect();
                    let encoded_pk = encode_pk_v1(&info.pk_specs, &pk_vals).map_err(from_exn)?;
                    let row_bytes = encoded_pk.len() + vals.len() * 32;
                    if !collector
                        .push(encoded_pk, vals, row_bytes)
                        .map_err(from_exn)?
                    {
                        break;
                    }
                }
                let (collected, outcome) = collector.finish().map_err(from_exn)?;
                total_rows += collected.len();
                ensure!(
                    attempt.signal(
                        &attempt_id,
                        Signal::Page {
                            rows: collected,
                            eof: outcome.is_eof,
                        },
                    ),
                    CliError::new("failed to register SQL page signal")
                );

                let high_marker = WatermarkMarker {
                    kind: WatermarkKind::High,
                    attempt_token: attempt_id.token,
                    table_binding_id: binding_id.clone(),
                    backfill_gen: 1,
                    chunk_index,
                };
                let high_lsn = emit_watermark_marker(&client, &high_marker)
                    .await
                    .map_err(from_exn)?;
                ensure!(
                    attempt.signal(&attempt_id, Signal::High(Lsn(high_lsn))),
                    CliError::new("failed to register HIGH signal")
                );

                bf.install(attempt, &encode).map_err(from_exn)?;
                let prev_pk = bf.durable.0.committed_pk.clone();
                let mut persisted: Option<PartialCoverage> = None;
                bf.publish(|cut, rows| {
                    let cov = publish_backfill_chunk(
                        &mut coordinator,
                        checkpoint_ref.as_ref(),
                        &binding_id,
                        prev_pk.as_ref(),
                        cut,
                        rows,
                    )
                    .map_err(to_engine)?;
                    persisted = Some(cov);
                    Ok(())
                })
                .map_err(from_exn)?;
                // Release already-published chunk rows from RAM so large tables
                // stay O(chunk_size) across arbitrarily many chunks.
                bf.rows.clear();
                let cov = persisted
                    .ok_or_raise(|| CliError::new("missing published partial coverage"))?;
                chunk_index += 1;

                match outcome.window_high {
                    PgWindowHigh::PlusInfinity => {
                        ensure!(
                            cov.complete,
                            CliError::new("EOF chunk must mark coverage complete")
                        );
                        println!(
                            "backfill ok: table={}.{} chunks={} rows={} complete=true cut_lsn={} snapshot={}",
                            quote_ident(&source.namespace),
                            quote_ident(table),
                            chunk_index,
                            total_rows,
                            cov.committed_cut_lsn,
                            coordinator.state().id
                        );
                        break;
                    }
                    PgWindowHigh::Finite(last_pk) => {
                        cursor_values =
                            Some(decode_pk_v1(&info.pk_specs, &last_pk).map_err(from_exn)?);
                    }
                }
            }
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use postberg_iceberg::IcebergCatalog;
    use postberg_iceberg::LocalFsCatalog;
    use postberg_index::LsmPkIndex;
    use postberg_pg::PkColumnType;

    use super::*;

    #[test]
    fn publish_backfill_chunk_commits_real_queryable_rows_to_iceberg() -> Result<()> {
        let dir = tempfile::tempdir().map_err(failure)?;
        let spool = dir.path().join("spool");
        std::fs::create_dir_all(&spool).map_err(failure)?;
        let cat = Arc::new(LocalFsCatalog::new(dir.path().join("table")).map_err(from_exn)?);
        let idx = Arc::new(LsmPkIndex::open(dir.path().join("index")).map_err(from_exn)?);
        let rel = Relation {
            id: 42,
            namespace: "public".into(),
            name: "bf_tbl".into(),
            identity: b'd',
            columns: vec![
                Column {
                    id: 1,
                    name: "id".into(),
                    oid: 23,
                    typmod: -1,
                    key: true,
                },
                Column {
                    id: 2,
                    name: "val".into(),
                    oid: 25,
                    typmod: -1,
                    key: false,
                },
            ],
        };
        let mut coordinator =
            Coordinator::open(cat.clone(), idx, Some(rel), "slot", 3).map_err(from_exn)?;
        let pk_specs = vec![PkColumnSpec {
            name: "id".into(),
            ty: PkColumnType::Int4,
        }];
        let encode = |row: &[PgValue]| -> postberg_engine::Result<EncodedPkKey> {
            Ok(EncodedPkKey(
                encode_pk_v1(&pk_specs, &row[..1]).map_err(to_engine)?,
            ))
        };
        let mut bf = Backfill::recover(
            DurableCursor(PartialCoverageDescriptor {
                committed_pk: None,
                committed_cut_lsn: Lsn(0),
                mandatory_future_scan_obligation: true,
                reset_generation: 1,
                membership_epoch: 1,
                complete: false,
            }),
            BTreeMap::new(),
        )
        .map_err(from_exn)?;

        for (chunk_idx, range, eof, lsn) in
            [(0u64, 1..=50i32, false, 100u64), (1, 51..=100, true, 200)]
        {
            let mut attempt = Attempt::register(
                "42:1".into(),
                1,
                chunk_idx,
                bf.working.clone(),
                &spool,
                1 << 20,
            )
            .map_err(from_exn)?;
            let aid = attempt.id.clone();
            assert!(attempt.signal(&aid, Signal::Low(Lsn(lsn - 10))));
            let page_rows: Vec<Vec<PgValue>> = range
                .map(|id| vec![PgValue::I32(id), PgValue::Text(format!("row-{id}"))])
                .collect();
            assert!(attempt.signal(
                &aid,
                Signal::Page {
                    rows: page_rows,
                    eof,
                }
            ));
            assert!(attempt.signal(&aid, Signal::High(Lsn(lsn))));
            bf.install(attempt, &encode).map_err(from_exn)?;
            let prev_pk = bf.durable.0.committed_pk.clone();
            bf.publish(|cut, rows| {
                let cov = publish_backfill_chunk(
                    &mut coordinator,
                    None,
                    "42:1",
                    prev_pk.as_ref(),
                    cut,
                    rows,
                )
                .map_err(to_engine)?;
                assert_eq!(cov.complete, eof);
                Ok(())
            })
            .map_err(from_exn)?;
        }

        // Verify Iceberg snapshots and Parquet data files hold all 100 queryable rows.
        assert_ne!(coordinator.state().id, 0);
        assert!(coordinator.state().files.len() >= 2);
        let loaded = cat
            .load()
            .map_err(from_exn)?
            .ok_or_raise(|| CliError::new("expected committed Iceberg state"))?;
        let total_file_rows: u64 = loaded.files.values().map(|f| f.count).sum();
        assert_eq!(total_file_rows, 100);
        let live = coordinator.live().map_err(from_exn)?;
        assert_eq!(live.len(), 100);
        Ok(())
    }
}
