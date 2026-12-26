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

//! Live PostgreSQL M2-D preflight and fenced online chunk backfill commands.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::env;

use exn::OptionExt;
use exn::ResultExt;
use exn::ensure;
use postberg_engine::Coordinator;
use postberg_engine::Crash;
use postberg_engine::admission::SpoolQuota;
use postberg_engine::backfill::Attempt;
use postberg_engine::backfill::Backfill;
use postberg_engine::backfill::Change as BackfillChange;
use postberg_engine::backfill::DurableCursor;
use postberg_engine::backfill::EncodedPkKey;
use postberg_engine::backfill::InstalledDelta;
use postberg_engine::backfill::Lsn;
use postberg_engine::backfill::PartialCoverageDescriptor;
use postberg_engine::backfill::PublishedCut;
use postberg_engine::backfill::Signal;
use postberg_engine::backfill::Transaction as BackfillTransaction;
use postberg_engine::checkpoint::Checkpoint;
use postberg_engine::cutover::PartialCoverage;
use postberg_pg::ChunkRowCollector;
use postberg_pg::ChunkSelectSpec;
use postberg_pg::Column;
use postberg_pg::DEFAULT_CHUNK_LOCK_TIMEOUT_MS;
use postberg_pg::DEFAULT_CHUNK_STATEMENT_TIMEOUT_MS;
use postberg_pg::Event;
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
use postberg_pg::extract_watermark_marker;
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
                 SELECT t.oid, t.depth, ch.relkind::text \
                 FROM tree t \
                 JOIN pg_class ch ON ch.oid = t.oid \
                 ORDER BY t.oid",
                &[&relid],
            )
            .await
            .map_err(failure)?;
        let mut max_depth = 0u32;
        let mut leaf_oids = Vec::new();
        for r in part_rows {
            let oid: u32 = r.try_get(0).map_err(failure)?;
            let depth = u32::try_from(r.try_get::<_, i32>(1).map_err(failure)?).map_err(failure)?;
            let child_kind: String = r.try_get(2).map_err(failure)?;
            if child_kind == "p" {
                max_depth = max_depth.max(depth.saturating_add(1));
            } else {
                max_depth = max_depth.max(depth);
                if depth == 1 {
                    leaf_oids.push(oid);
                }
            }
        }
        Some(PartitionTopology {
            max_depth,
            leaf_oids,
            partition_topology_generation: 1,
            direct_partition_truncate_prohibited: true,
            uncontrolled_populated_attach_blocked: true,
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
        None => {
            let candidate_uniq: Option<String> = if relkind == 'r' {
                client
                    .query_opt(
                        "SELECT ic.relname \
                         FROM pg_index ui \
                         JOIN pg_class ic ON ic.oid = ui.indexrelid \
                         WHERE ui.indrelid = $1 \
                           AND ui.indisunique AND ui.indisvalid AND ui.indimmediate \
                           AND ui.indpred IS NULL \
                           AND NOT EXISTS ( \
                               SELECT 1 FROM pg_constraint ucon WHERE ucon.conindid = ui.indexrelid \
                           ) \
                           AND ui.indnkeyatts > 0 \
                           AND NOT EXISTS ( \
                               SELECT 1 \
                               FROM unnest(ui.indkey[0:ui.indnkeyatts-1]) AS k(attnum) \
                               LEFT JOIN pg_attribute ua ON ua.attrelid = $1 AND ua.attnum = k.attnum \
                               WHERE k.attnum <= 0 OR ua.attnum IS NULL OR NOT ua.attnotnull OR ua.attisdropped OR ua.attgenerated <> '' OR ua.atttypid NOT IN (17, 20, 21, 23, 25, 1043, 1082, 1114, 1184, 2950) \
                           ) \
                         ORDER BY ic.relname \
                         LIMIT 1",
                        &[&relid],
                    )
                    .await
                    .map_err(failure)?
                    .map(|r| r.try_get(0).map_err(failure))
                    .transpose()?
            } else {
                None
            };
            return Err(from_exn(exn::Exn::new(postberg_pg::missing_pk_error(
                &source.namespace,
                table,
                &replident_str,
                candidate_uniq.as_deref(),
            ))));
        }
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
    let pub_row = match client
        .query_opt(pub_sql, &[&source.publication, &source.namespace, &table])
        .await
        .map_err(failure)?
    {
        Some(row) => row,
        None => {
            if relkind == 'p' {
                let pub_check = client
                    .query_opt(
                        "SELECT p.pubviaroot, (p.puballtables OR pr.oid IS NOT NULL) \
                         FROM pg_publication p \
                         LEFT JOIN pg_publication_rel pr ON pr.prpubid = p.oid AND pr.prrelid = $2 \
                         WHERE p.pubname = $1",
                        &[&source.publication, &relid],
                    )
                    .await
                    .map_err(failure)?;
                if let Some(row) = pub_check {
                    let pubviaroot: bool = row.try_get(0).map_err(failure)?;
                    let member: bool = row.try_get(1).map_err(failure)?;
                    if member && !pubviaroot {
                        return Err(from_exn(exn::Exn::new(
                            postberg_pg::partitioned_via_root_error(
                                &source.namespace,
                                table,
                                &source.publication,
                            ),
                        )));
                    }
                }
            }
            exn::bail!(CliError::new(format!(
                "table {}.{} not covered by publication {}",
                source.namespace, table, source.publication
            )));
        }
    };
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
    let rt = crate::runtime().map_err(failure)?;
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
            let expected_index = (!info.validated.is_partitioned_root)
                .then_some(info.pk_index_name.as_str());
            let plan =
                verify_chunk_index_scan(&client, &chunk_query, &[], expected_index).await;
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

/// Convert proleptic Gregorian days since `1970-01-01` to `(year, month, day)` using
/// exact integer arithmetic (Howard Hinnant's civil-from-days algorithm).
fn civil_from_unix_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let mut y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    if m <= 2 {
        y += 1;
    }
    (y, m as u32, d as u32)
}

fn format_pg_date_literal(days: i32) -> String {
    let (y, m, d) = civil_from_unix_days(i64::from(days));
    if y <= 0 {
        let bc = 1 - y;
        format!("DATE '{bc:04}-{m:02}-{d:02} BC'")
    } else {
        format!("DATE '{y:04}-{m:02}-{d:02}'")
    }
}

fn format_pg_timestamp_literal(us: i64, tz: bool) -> String {
    let total_secs = us.div_euclid(1_000_000);
    let sub_us = us.rem_euclid(1_000_000);
    let days = total_secs.div_euclid(86_400);
    let sod = total_secs.rem_euclid(86_400);
    let hour = sod / 3_600;
    let min = (sod % 3_600) / 60;
    let sec = sod % 60;
    let (y, m, d) = civil_from_unix_days(days);
    let kind = if tz { "TIMESTAMPTZ" } else { "TIMESTAMP" };
    let offset = if tz { "+00" } else { "" };
    if y <= 0 {
        let bc = 1 - y;
        format!("{kind} '{bc:04}-{m:02}-{d:02} {hour:02}:{min:02}:{sec:02}.{sub_us:06}{offset} BC'")
    } else {
        format!("{kind} '{y:04}-{m:02}-{d:02} {hour:02}:{min:02}:{sec:02}.{sub_us:06}{offset}'")
    }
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
        .zip(&spec.pk_columns)
        .map(|(val, col)| match (col.ty, val) {
            // Parenthesize signed integers so minimum values like `(-9223372036854775808)::bigint`
            // do not collide with PostgreSQL's `::` precedence over unary `-`.
            (_, PgValue::I16(v)) => Ok(format!("({v})")),
            (_, PgValue::I32(v)) => Ok(format!("({v})")),
            (_, PgValue::I64(v)) => Ok(format!("({v})")),
            (_, PgValue::Text(s)) => Ok(format!("'{}'", s.replace('\'', "''"))),
            (_, PgValue::Bytes(b)) => Ok(format!("'\\x{}'::bytea", hex::encode(b))),
            (_, PgValue::Uuid(u)) => Ok(format!("'{}'::uuid", Uuid::from_bytes(*u))),
            (postberg_pg::PkColumnType::Date, PgValue::Date(days)) => {
                Ok(format_pg_date_literal(*days))
            }
            (postberg_pg::PkColumnType::Timestamp, PgValue::Timestamp(us)) => {
                Ok(format_pg_timestamp_literal(*us, false))
            }
            (postberg_pg::PkColumnType::Timestamptz, PgValue::Timestamp(us)) => {
                Ok(format_pg_timestamp_literal(*us, true))
            }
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
                attnum: col.attnum,
                initial_default: None,
            })
            .collect(),
        attnum_field_ids: std::collections::BTreeMap::new(),
        relfilenode: None,
        pk_attnums: info.validated.pk_attnums.clone(),
    }
}

/// Fail closed when resuming an interrupted `Building` backfill if the live
/// PostgreSQL table definition or primary-key index order diverged from the
/// persisted Iceberg snapshot relation (for example `PRIMARY KEY (b, a)` changed
/// to `(a, b)`, or resuming a pre-`pk_attnums` legacy reverse-attnum table).
fn validate_resumed_backfill_relation(persisted: &Relation, live: &Relation) -> Result<()> {
    ensure!(
        persisted.id == live.id
            && persisted.namespace == live.namespace
            && persisted.name == live.name,
        CliError::new(format!(
            "resumed backfill source table {}.{} changed identity; resnapshot required",
            live.namespace, live.name
        ))
    );
    let persisted_pk = persisted.pk_column_indices().map_err(from_exn)?;
    let live_pk = live.pk_column_indices().map_err(from_exn)?;
    fn pk_sig<'a>(rel: &'a Relation, indices: &[usize]) -> Vec<(i16, &'a str, u32, i32)> {
        indices
            .iter()
            .map(|&i| {
                let c = &rel.columns[i];
                (c.attnum, c.name.as_str(), c.oid, c.typmod)
            })
            .collect()
    }
    ensure!(
        pk_sig(persisted, &persisted_pk) == pk_sig(live, &live_pk),
        CliError::new(format!(
            "resumed backfill primary key definition or key order changed for {}.{}; resnapshot required",
            live.namespace, live.name
        ))
    );
    fn col_sig(rel: &Relation) -> Vec<(i16, &str, u32, i32, bool)> {
        rel.columns
            .iter()
            .map(|c| (c.attnum, c.name.as_str(), c.oid, c.typmod, c.key))
            .collect()
    }
    ensure!(
        col_sig(persisted) == col_sig(live),
        CliError::new(format!(
            "resumed backfill schema changed for {}.{}; resnapshot required",
            live.namespace, live.name
        ))
    );
    Ok(())
}

/// Build a full-width tuple containing only the decoded primary-key columns
/// (non-PK columns set to `PgValue::Null`) for issuing a key-only delete into
/// [`Coordinator::delete`].
fn key_tuple_from_encoded(
    total_columns: usize,
    pk_specs: &[PkColumnSpec],
    pk_positions: &[usize],
    encoded_pk: &EncodedPkKey,
) -> Result<Vec<PgValue>> {
    let pk_vals = decode_pk_v1(pk_specs, &encoded_pk.0).map_err(from_exn)?;
    let mut row = vec![PgValue::Null; total_columns];
    for (&pos, val) in pk_positions.iter().zip(pk_vals) {
        row[pos] = val;
    }
    Ok(row)
}

/// Atomically materialize a reconciled backfill delta (new chunk rows, WAL
/// updates to covered prefix keys, WAL tombstones, and truncates) together with
/// its durable [`PartialCoverage`] cutover state in ONE replayable checkpoint
/// intent and catalog commit (`prepare_with_coverage`).
pub fn publish_backfill_delta(
    coordinator: &mut Coordinator,
    pk_specs: &[PkColumnSpec],
    pk_positions: &[usize],
    cut: &PublishedCut,
    delta: &InstalledDelta,
) -> Result<PartialCoverage> {
    let mut cov = PartialCoverage::from(cut.0.clone());
    if delta.cleared {
        coordinator.truncate();
    }
    let total_columns = coordinator.relation().columns.len();
    for encoded_pk in &delta.deletes {
        let key_row = key_tuple_from_encoded(total_columns, pk_specs, pk_positions, encoded_pk)?;
        coordinator.delete(&key_row).map_err(from_exn)?;
    }
    for full in delta.upserts.values() {
        coordinator.insert(full.values.clone()).map_err(from_exn)?;
    }
    let mut target_lsn = cov.committed_cut_lsn;
    if target_lsn <= coordinator.acknowledged() {
        target_lsn = coordinator.acknowledged().saturating_add(1);
        cov.committed_cut_lsn = target_lsn;
    }
    cov.reset_generation = coordinator.state().reset_generation + u64::from(delta.cleared);
    coordinator
        .flush_with_coverage(target_lsn, cov.clone(), Crash::None)
        .map_err(from_exn)?;
    Ok(cov)
}

struct BackfillTableCodec {
    rel: Relation,
    pk_specs: Vec<PkColumnSpec>,
    pk_positions: Vec<usize>,
}

impl BackfillTableCodec {
    fn encode_pk(&self, vals: &[PgValue]) -> Result<EncodedPkKey> {
        let pk_vals: Vec<PgValue> = self.pk_positions.iter().map(|&p| vals[p].clone()).collect();
        Ok(EncodedPkKey(
            encode_pk_v1(&self.pk_specs, &pk_vals).map_err(from_exn)?,
        ))
    }
}

fn backfill_relation_compatible(expected: &Relation, wire: &Relation) -> bool {
    expected.columns.len() == wire.columns.len()
        && expected.columns.iter().zip(&wire.columns).all(|(e, w)| {
            e.name == w.name && e.oid == w.oid && e.typmod == w.typmod && e.key == w.key
        })
}

#[derive(serde::Serialize, serde::Deserialize)]
struct StreamedBackfillRecord {
    subxid: u32,
    rel_id: u32,
    change: BackfillChange,
}

fn approx_backfill_change_bytes(change: &BackfillChange) -> usize {
    let val_bytes = |v: &PgValue| -> usize {
        match v {
            PgValue::Text(s) => s.len() + 24,
            PgValue::Bytes(b) => b.len() + 24,
            _ => 24,
        }
    };
    let row_bytes = |row: &[PgValue]| -> usize { row.iter().map(val_bytes).sum::<usize>() + 32 };
    match change {
        BackfillChange::Insert(vals) => row_bytes(vals),
        BackfillChange::Update {
            old_pk,
            before,
            after,
        } => old_pk.0.len() + before.as_deref().map_or(0, row_bytes) + row_bytes(after) + 32,
        BackfillChange::Delete(pk) => pk.0.len() + 32,
        BackfillChange::Truncate | BackfillChange::SchemaBarrier { .. } => 32,
    }
}

struct StreamedBackfillTx {
    /// In-memory `(subxid, rel_id, change)` records before spool threshold is crossed.
    ram: Vec<(u32, u32, BackfillChange)>,
    ram_bytes: usize,
    spilled: Option<std::io::BufWriter<tempfile::NamedTempFile>>,
    aborted_subs: BTreeSet<u32>,
}

impl StreamedBackfillTx {
    fn new() -> Self {
        Self {
            ram: Vec::new(),
            ram_bytes: 0,
            spilled: None,
            aborted_subs: BTreeSet::new(),
        }
    }

    fn push(
        &mut self,
        dir: &std::path::Path,
        threshold: usize,
        subxid: u32,
        rel_id: u32,
        change: BackfillChange,
    ) -> Result<()> {
        if self.aborted_subs.contains(&subxid) {
            return Ok(());
        }
        let est = approx_backfill_change_bytes(&change);
        if self.spilled.is_none() && self.ram_bytes.saturating_add(est) >= threshold {
            let file = tempfile::NamedTempFile::new_in(dir).map_err(failure)?;
            let mut writer = std::io::BufWriter::new(file);
            for (s, r, c) in std::mem::take(&mut self.ram) {
                if self.aborted_subs.contains(&s) {
                    continue;
                }
                let rec = StreamedBackfillRecord {
                    subxid: s,
                    rel_id: r,
                    change: c,
                };
                serde_json::to_writer(&mut writer, &rec).map_err(failure)?;
                std::io::Write::write_all(&mut writer, b"\n").map_err(failure)?;
            }
            self.ram_bytes = 0;
            self.spilled = Some(writer);
        }
        if let Some(writer) = &mut self.spilled {
            let rec = StreamedBackfillRecord {
                subxid,
                rel_id,
                change,
            };
            serde_json::to_writer(&mut *writer, &rec).map_err(failure)?;
            std::io::Write::write_all(writer, b"\n").map_err(failure)?;
        } else {
            self.ram_bytes = self.ram_bytes.saturating_add(est);
            self.ram.push((subxid, rel_id, change));
        }
        Ok(())
    }

    fn abort_subxid(&mut self, subxid: u32) {
        self.aborted_subs.insert(subxid);
        if self.spilled.is_none() {
            self.ram.retain(|(s, _, _)| *s != subxid);
            self.ram_bytes = self
                .ram
                .iter()
                .map(|(_, _, c)| approx_backfill_change_bytes(c))
                .sum();
        }
    }

    fn hold_into_attempt(
        mut self,
        target_rel_id: u32,
        end: u64,
        attempt: &mut Attempt,
    ) -> Result<()> {
        if let Some(mut writer) = self.spilled.take() {
            std::io::Write::flush(&mut writer).map_err(failure)?;
            let file = writer.into_inner().map_err(failure)?;
            let reader = std::io::BufReader::new(file.reopen().map_err(failure)?);
            let aborted = self.aborted_subs;
            let iter = serde_json::Deserializer::from_reader(reader)
                .into_iter::<StreamedBackfillRecord>()
                .filter_map(move |res| match res {
                    Ok(rec) if rec.rel_id == target_rel_id && !aborted.contains(&rec.subxid) => {
                        Some(Ok(rec.change))
                    }
                    Ok(_) => None,
                    Err(e) => Some(Err(e)),
                });
            let _ = attempt
                .hold_stream(Lsn(end), iter, |e| {
                    exn::Exn::new(e).raise(postberg_engine::EngineError::new(
                        "failed reading spooled streamed backfill transaction",
                    ))
                })
                .map_err(from_exn)?;
        } else {
            let aborted = self.aborted_subs;
            let iter = self
                .ram
                .into_iter()
                .filter(move |(sub, oid, _)| *oid == target_rel_id && !aborted.contains(sub))
                .map(|(_, _, c)| Ok::<BackfillChange, std::convert::Infallible>(c));
            let _ = attempt
                .hold_stream(Lsn(end), iter, |never| match never {})
                .map_err(from_exn)?;
        }
        Ok(())
    }
}

struct StreamedBackfillPool {
    dir: std::path::PathBuf,
    threshold: usize,
    txs: BTreeMap<u32, StreamedBackfillTx>,
}

impl StreamedBackfillPool {
    fn new(dir: std::path::PathBuf, threshold: usize) -> Self {
        Self {
            dir,
            threshold: threshold.max(1),
            txs: BTreeMap::new(),
        }
    }

    fn push(
        &mut self,
        top_xid: u32,
        subxid: u32,
        rel_id: u32,
        change: BackfillChange,
    ) -> Result<()> {
        let tx = self
            .txs
            .entry(top_xid)
            .or_insert_with(StreamedBackfillTx::new);
        tx.push(&self.dir, self.threshold, subxid, rel_id, change)
    }

    fn abort(&mut self, xid: u32, subxid: u32) {
        if subxid == 0 || subxid == xid {
            self.txs.remove(&xid);
        } else {
            self.txs
                .entry(xid)
                .or_insert_with(StreamedBackfillTx::new)
                .abort_subxid(subxid);
        }
    }

    fn remove(&mut self, xid: u32) -> Option<StreamedBackfillTx> {
        self.txs.remove(&xid)
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Pure WAL frame state machine threads explicit table codecs, stream buffers, and attempt state"
)]
fn apply_backfill_wal_frame(
    frame: postberg_pg::Frame,
    target_rel_id: u32,
    tables: &BTreeMap<u32, BackfillTableCodec>,
    attempt_start_lsn: u64,
    attempt: &mut Attempt,
    streamed_xids: &mut StreamedBackfillPool,
    current_changes: &mut Vec<BackfillChange>,
    active_stream_xid: &mut Option<u32>,
) -> Result<()> {
    let push_change = |oid: u32,
                       change: BackfillChange,
                       subxid: Option<u32>,
                       active_stream_xid: Option<u32>,
                       streamed_xids: &mut StreamedBackfillPool,
                       current_changes: &mut Vec<BackfillChange>|
     -> Result<()> {
        if let Some(top_xid) = active_stream_xid {
            let sub = subxid.unwrap_or(top_xid);
            streamed_xids.push(top_xid, sub, oid, change)?;
        } else if oid == target_rel_id {
            current_changes.push(change);
        }
        Ok(())
    };

    match frame.event {
        Event::Relation(wire_rel) => {
            let oid = wire_rel.id;
            let interested = active_stream_xid.is_some() || oid == target_rel_id;
            if interested
                && let Some(codec) = tables.get(&oid)
                && !backfill_relation_compatible(&codec.rel, &wire_rel)
            {
                push_change(
                    oid,
                    BackfillChange::SchemaBarrier { compatible: false },
                    frame.xid,
                    *active_stream_xid,
                    streamed_xids,
                    current_changes,
                )?;
            }
        }
        Event::Begin { .. } => {
            current_changes.clear();
        }
        Event::StreamStart { xid, .. } => {
            *active_stream_xid = Some(xid);
        }
        Event::StreamStop => {
            *active_stream_xid = None;
        }
        Event::StreamAbort { xid, subxid } => {
            streamed_xids.abort(xid, subxid);
            if (subxid == 0 || subxid == xid) && *active_stream_xid == Some(xid) {
                *active_stream_xid = None;
            }
        }
        Event::Insert { rel: oid, new } => {
            let interested = active_stream_xid.is_some() || oid == target_rel_id;
            if interested && let Some(codec) = tables.get(&oid) {
                let vals = codec.rel.values(&new).map_err(from_exn)?;
                push_change(
                    oid,
                    BackfillChange::Insert(vals),
                    frame.xid,
                    *active_stream_xid,
                    streamed_xids,
                    current_changes,
                )?;
            }
        }
        Event::Update {
            rel: oid,
            old,
            key_only,
            new,
        } => {
            let interested = active_stream_xid.is_some() || oid == target_rel_id;
            if interested && let Some(codec) = tables.get(&oid) {
                let mut after = codec.rel.values(&new).map_err(from_exn)?;
                let old_vals = old
                    .as_ref()
                    .map(|t| codec.rel.values(t).map_err(from_exn))
                    .transpose()?;
                if let Some(old_row) = &old_vals {
                    for &p in &codec.pk_positions {
                        if after[p] == PgValue::Unchanged
                            && old_row[p] != PgValue::Null
                            && old_row[p] != PgValue::Unchanged
                        {
                            after[p] = old_row[p].clone();
                        }
                    }
                }
                let old_pk = match &old_vals {
                    Some(b) => codec.encode_pk(b)?,
                    None => codec.encode_pk(&after)?,
                };
                // Never treat a `key_only` (`'K'`) old tuple as a full pre-image; its non-PK
                // slots are SQL `NULL` placeholders, not real column values.
                let before = old_vals.filter(|_| !key_only);
                push_change(
                    oid,
                    BackfillChange::Update {
                        old_pk,
                        before,
                        after,
                    },
                    frame.xid,
                    *active_stream_xid,
                    streamed_xids,
                    current_changes,
                )?;
            }
        }
        Event::Delete { rel: oid, old, .. } => {
            let interested = active_stream_xid.is_some() || oid == target_rel_id;
            if interested && let Some(codec) = tables.get(&oid) {
                let old_vals = codec.rel.values(&old).map_err(from_exn)?;
                let old_pk = codec.encode_pk(&old_vals)?;
                push_change(
                    oid,
                    BackfillChange::Delete(old_pk),
                    frame.xid,
                    *active_stream_xid,
                    streamed_xids,
                    current_changes,
                )?;
            }
        }
        Event::Truncate { relations, .. } => {
            for oid in relations {
                let interested = active_stream_xid.is_some() || oid == target_rel_id;
                if interested && tables.contains_key(&oid) {
                    push_change(
                        oid,
                        BackfillChange::Truncate,
                        frame.xid,
                        *active_stream_xid,
                        streamed_xids,
                        current_changes,
                    )?;
                }
            }
        }
        Event::Commit { end, .. } => {
            let changes = std::mem::take(current_changes);
            if !changes.is_empty() && end > attempt_start_lsn {
                attempt
                    .hold(&BackfillTransaction {
                        end_lsn: Lsn(end),
                        changes,
                    })
                    .map_err(from_exn)?;
            }
        }
        Event::StreamCommit { xid, end, .. } => {
            if let Some(tx) = streamed_xids.remove(xid)
                && end > attempt_start_lsn
            {
                tx.hold_into_attempt(target_rel_id, end, attempt)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Decode PostgreSQL logical replication WAL frames up to and including the
/// matching `HIGH` watermark marker for `attempt`, holding every committed
/// transaction past `attempt_start_lsn` in `attempt` so [`Backfill::install_delta`]
/// reconciles both inter-window (`<= low_lsn`, prefix-only) and in-window
/// (`low_lsn < end_lsn <= high_lsn`, prefix + window) mutations atomically.
#[expect(
    clippy::too_many_arguments,
    reason = "WAL drain helper threads explicit relation map, watermark, and stream state handles"
)]
async fn drain_wal_through_high(
    pg: &mut postberg_pg::Replication,
    target_rel_id: u32,
    tables: &BTreeMap<u32, BackfillTableCodec>,
    attempt_start_lsn: u64,
    high_marker: &WatermarkMarker,
    durable_ack: u64,
    attempt: &mut Attempt,
    streamed_xids: &mut StreamedBackfillPool,
) -> Result<()> {
    let mut current_changes: Vec<BackfillChange> = Vec::new();
    let mut active_stream_xid: Option<u32> = None;

    loop {
        let frame = pg.next_frame(durable_ack).await.map_err(from_exn)?;
        if let Some((_msg_lsn, marker)) =
            extract_watermark_marker(&frame.event).map_err(from_exn)?
            && marker.kind == WatermarkKind::High
            && marker.attempt_token == high_marker.attempt_token
            && marker.table_binding_id == high_marker.table_binding_id
            && marker.chunk_index == high_marker.chunk_index
        {
            break;
        }
        apply_backfill_wal_frame(
            frame,
            target_rel_id,
            tables,
            attempt_start_lsn,
            attempt,
            streamed_xids,
            &mut current_changes,
            &mut active_stream_xid,
        )?;
    }
    Ok(())
}

/// Run `postberg backfill --config FILE`: executes live MVCC `xid8`-fenced chunk scans with
/// `postberg.wm` LOW/HIGH markers, consumes and reconciles decoded WAL through each `HIGH`
/// marker, and atomically commits each reconciled chunk plus its durable `PartialCoverage`
/// cursor into a managed `Generation::Building` table checkpoint outside the Tokio runtime.
pub fn run_backfill(config: Config, chunk_max_rows: usize, chunk_max_bytes: usize) -> Result<()> {
    let _lock = config.writer_lock()?;
    let spool_dir = config
        .spool_dir
        .clone()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_raise(|| CliError::new("backfill requires explicit spool_dir"))?;
    std::fs::create_dir_all(&spool_dir).map_err(failure)?;
    let canonical_spool = spool_dir.canonicalize().map_err(failure)?;
    // Validate spool policy (including disallowed `/tmp`) BEFORE sweeping stale dirs.
    let _ = SpoolQuota::new(
        &canonical_spool,
        config.spool_limits(),
        config.allow_tmp_spool(),
    )
    .map_err(from_exn)?;
    let _ = postberg_engine::sweep_stale_spool_dirs(&canonical_spool).map_err(from_exn)?;

    let source = config
        .source
        .as_ref()
        .ok_or_raise(|| CliError::new("missing [source]"))?;
    let tables = source.table_names().map_err(from_exn)?;
    let destinations = config.destinations()?;
    let index_budget = config.index_budget(destinations.len())?;
    let version = config.version();
    let spill_pool = postberg_engine::SpillPool::new(&canonical_spool).map_err(from_exn)?;
    let store = config.protected_store()?;
    let password = env::var("PGPASSWORD").unwrap_or_default();
    let rt = crate::runtime().map_err(failure)?;

    // All async PostgreSQL calls run via targeted `rt.block_on(...)` calls while ALL
    // synchronous `Checkpoint`, `IcebergCatalog` (`reqwest::blocking`), and `Coordinator`
    // work executes on this plain OS thread outside the Tokio runtime.
    let mut source_credits = postberg_engine::Credits::default();
    let (mut pg, lineage) = rt.block_on(crate::connect_source(
        source,
        &password,
        config.wire_limit(),
        &mut source_credits,
    ))?;
    let (mut slot, observation) = crate::live_slot(source, lineage)?;
    let epoch = config.checkpoint_epoch(&*store)?;

    let cp = if Checkpoint::exists(&*store).map_err(from_exn)? {
        let saved_slot = Checkpoint::inspect_slot(&*store, observation.as_ref())
            .map_err(from_exn)?
            .ok_or_raise(|| CliError::new("lost checkpoint"))?;
        let is_pure_addition = saved_slot.source_system_id == slot.source_system_id
            && saved_slot.database_oid == slot.database_oid
            && saved_slot.slot_name == slot.slot_name
            && saved_slot.plugin == slot.plugin
            && saved_slot.publication_name == slot.publication_name
            && saved_slot.publication_epoch == slot.publication_epoch
            && saved_slot.timeline_id == slot.timeline_id
            && saved_slot.timeline_divergence_lsn == slot.timeline_divergence_lsn
            && saved_slot
                .tables
                .iter()
                .all(|(k, v)| slot.tables.get(k) == Some(v))
            && slot.tables.len() > saved_slot.tables.len();
        if is_pure_addition {
            let cp = config.acquire(
                store.clone(),
                &saved_slot,
                epoch,
                &destinations,
                observation.as_ref(),
            )?;
            let obs = observation
                .as_ref()
                .ok_or_raise(|| CliError::new("missing live slot observation"))?;
            let _added = cp.onboard_tables(obs, &mut slot).map_err(from_exn)?;
            cp
        } else {
            ensure!(
                Checkpoint::verify_slot(&*store, observation.as_ref(), &mut slot)
                    .map_err(from_exn)?,
                CliError::new("lost checkpoint")
            );
            config.acquire(
                store.clone(),
                &slot,
                epoch,
                &destinations,
                observation.as_ref(),
            )?
        }
    } else {
        // Fresh destination: mirror `postberg run`'s safe slot bootstrap so fresh
        // destinations never hit a Catch-22 while pre-existing orphaned slots without
        // a checkpoint still fail closed via `slot.claim`.
        let all_empty = destinations
            .iter()
            .map(|d| {
                let _metadata = postberg_engine::Credits::catalog().map_err(from_exn)?;
                Ok(
                    postberg_iceberg::head(&d.catalog.metadata().map_err(from_exn)?)
                        .map_err(from_exn)?
                        .is_none(),
                )
            })
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .all(|empty| empty);
        ensure!(
            all_empty,
            CliError::new("cannot adopt an existing destination without checkpoint")
        );
        slot.claim(&*store, epoch, observation.is_some(), config.wire_limit())
            .map_err(from_exn)?;
        crate::bootstrap_fault("before-create")?;
        let created = rt
            .block_on(pg.create_owned_slot(&password))
            .map_err(from_exn)?;
        crate::bootstrap_fault("after-create")?;
        slot.creation_consistent_point_lsn = created.lsn();
        // Release the snapshot guard's ACCESS SHARE lock before running xid8 fences.
        drop(created);
        let cp = config.acquire(
            store.clone(),
            &slot,
            epoch,
            &destinations,
            observation.as_ref(),
        )?;
        store
            .delete(&format!("{}/creating-slot.json", store.root()))
            .map_err(from_exn)?;
        cp
    };

    let start_wal_lsn = cp
        .root()
        .checkpointed_lsn
        .max(slot.creation_consistent_point_lsn);
    let mut pending_tables = Vec::new();
    for table in &tables {
        let primary_binding = config.binding(&slot, table)?;
        let primary_key = primary_binding.key();
        if let Some(existing) = cp.table(&primary_key) {
            if existing.is_serving_complete() {
                println!(
                    "backfill skip: table={}.{} already serving (snapshot={} lsn={})",
                    quote_ident(&source.namespace),
                    quote_ident(table),
                    existing.last_snapshot_id,
                    existing.covered_through_lsn
                );
                continue;
            }
            if existing.is_initial_building()
                && existing.last_snapshot_id != 0
                && let Some(cov) = existing.partial_coverage.as_ref().filter(|p| p.complete)
            {
                cp.complete_initial_backfill(primary_key, cov.committed_cut_lsn)
                    .map_err(from_exn)?;
                println!(
                    "backfill ok: table={}.{} chunks=0 rows=0 complete=true cut_lsn={} snapshot={}",
                    quote_ident(&source.namespace),
                    quote_ident(table),
                    cov.committed_cut_lsn,
                    existing.last_snapshot_id
                );
                continue;
            }
            ensure!(
                existing.is_initial_building() || existing.last_snapshot_id == 0,
                CliError::new(format!(
                    "table {}.{} has an active cutover or resync generation; resolve it before running backfill",
                    source.namespace, table
                ))
            );
        }
        pending_tables.push((table.clone(), primary_binding));
    }

    if pending_tables.is_empty() {
        cp.drain().map_err(from_exn)?;
        return Ok(());
    }

    let client = rt
        .block_on(source.connect_sql(&password))
        .map_err(from_exn)?;

    // Preflight and register every pending table in durable `Building` state before
    // emitting chunk 0 so `table-uuid` is populated prior to `begin_initial_backfill`
    // and any crash mid-run leaves all onboarded tables cleanly resumable.
    let mut prepared = Vec::with_capacity(pending_tables.len());
    for (table, primary_binding) in pending_tables {
        let info = rt.block_on(live_preflight(&client, source, &table, "postberg"))?;
        let rel = relation_from_preflight(source, &table, &info);
        let dest = destinations
            .iter()
            .find(|d| d.name.as_deref() == Some(table.as_str()))
            .or_else(|| (destinations.len() == 1).then(|| &destinations[0]))
            .ok_or_raise(|| CliError::new(format!("missing destination for table {table}")))?;
        let index = dest.index(index_budget)?;
        let (coordinator, initial_table_cp) = Coordinator::open_initial_backfill_with_spool(
            dest.catalog.clone(),
            index,
            Some(rel.clone()),
            &slot.slot_name,
            version,
            cp.clone(),
            primary_binding,
            start_wal_lsn,
            Some((spill_pool.clone(), config.spool_threshold())),
        )
        .map_err(from_exn)?;
        if coordinator.state().id != 0 {
            validate_resumed_backfill_relation(coordinator.relation(), &rel)?;
        }
        prepared.push((table, info, rel, coordinator, initial_table_cp));
    }

    rt.block_on(pg.start(start_wal_lsn)).map_err(from_exn)?;
    let safe_wal_ack = || {
        cp.root()
            .checkpointed_lsn
            .max(slot.creation_consistent_point_lsn)
    };
    let mut tables_by_rel: BTreeMap<u32, BackfillTableCodec> = BTreeMap::new();
    for (_table, info, rel, _coordinator, _initial_table_cp) in &prepared {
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
        tables_by_rel.insert(
            rel.id,
            BackfillTableCodec {
                rel: rel.clone(),
                pk_specs: info.pk_specs.clone(),
                pk_positions,
            },
        );
    }
    let mut streamed_xids =
        StreamedBackfillPool::new(canonical_spool.clone(), config.spool_threshold());

    for (table, info, rel, mut coordinator, initial_table_cp) in prepared {
        let pk_positions = tables_by_rel
            .get(&rel.id)
            .ok_or_raise(|| CliError::new(format!("missing backfill codec for table {table}")))?
            .pk_positions
            .clone();
        let binding_id = coordinator.binding_id();
        let initial_descriptor = initial_table_cp
            .partial_coverage
            .clone()
            .map(PartialCoverageDescriptor::from)
            .unwrap_or(PartialCoverageDescriptor {
                committed_pk: None,
                committed_cut_lsn: Lsn(initial_table_cp.covered_through_lsn),
                mandatory_future_scan_obligation: true,
                reset_generation: initial_table_cp.reset_generation,
                membership_epoch: initial_table_cp.binding.membership_epoch,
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
            let attempt_start_lsn = bf.working.0.committed_cut_lsn.0;
            let mut attempt = Attempt::register(
                binding_id.clone(),
                1,
                chunk_index,
                bf.working.clone(),
                &canonical_spool,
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
            let low_lsn = rt
                .block_on(emit_watermark_marker(&client, &low_marker))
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
            let _receipt = rt
                .block_on(run_xid8_visibility_fence(
                    &mut fence_backend,
                    VisibilityFenceConfig::default(),
                ))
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

            let copy_limit = chunk_max_bytes.saturating_add(64 << 20);
            let wire_limit = config.wire_limit() as usize;
            let overhead = rel.columns.len() * std::mem::size_of::<PgValue>() + 64;
            let mut collector =
                ChunkRowCollector::new(chunk_max_rows, chunk_max_bytes).map_err(from_exn)?;
            let (collected, outcome) = rt.block_on(async {
                client
                    .batch_execute("BEGIN READ ONLY")
                    .await
                    .map_err(failure)?;
                let sql_result: Result<()> = async {
                    client
                        .batch_execute(&query_meta.setup_sql)
                        .await
                        .map_err(failure)?;
                    let mut callback_err: Option<exn::Exn<CliError>> = None;
                    let stream_res = postberg_pg::copy_query_binary_stream(
                        &client,
                        &rel,
                        &select_sql,
                        wire_limit,
                        copy_limit,
                        |vals, row_wire| {
                            let pk_vals: Vec<PgValue> =
                                pk_positions.iter().map(|&p| vals[p].clone()).collect();
                            let encoded_pk = match encode_pk_v1(&info.pk_specs, &pk_vals) {
                                Ok(pk) => pk,
                                Err(err) => {
                                    callback_err = Some(from_exn(err));
                                    return Ok(false);
                                }
                            };
                            let row_bytes = row_wire
                                .saturating_add(encoded_pk.len())
                                .saturating_add(overhead);
                            match collector.push(encoded_pk, vals, row_bytes) {
                                Ok(keep) => Ok(keep),
                                Err(err) => {
                                    callback_err = Some(from_exn(err));
                                    Ok(false)
                                }
                            }
                        },
                    )
                    .await
                    .map_err(from_exn);
                    if let Some(err) = callback_err {
                        return Err(err);
                    }
                    stream_res
                }
                .await;
                match sql_result {
                    Ok(()) => {
                        client.batch_execute("COMMIT").await.map_err(failure)?;
                        collector.finish().map_err(from_exn)
                    }
                    Err(err) => {
                        let _ = client.batch_execute("ROLLBACK").await;
                        Err(err)
                    }
                }
            })?;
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
            let high_lsn = rt
                .block_on(emit_watermark_marker(&client, &high_marker))
                .map_err(from_exn)?;
            ensure!(
                attempt.signal(&attempt_id, Signal::High(Lsn(high_lsn))),
                CliError::new("failed to register HIGH signal")
            );

            // Consume and reconcile decoded WAL frames through the matching HIGH marker
            // so concurrent updates, inserts, and deletes committed both before LOW
            // and between LOW and HIGH are faithfully applied without mutating the
            // working cursor ahead of `install_delta`.
            rt.block_on(drain_wal_through_high(
                &mut pg,
                rel.id,
                &tables_by_rel,
                attempt_start_lsn,
                &high_marker,
                safe_wal_ack(),
                &mut attempt,
                &mut streamed_xids,
            ))?;
            let total_columns = rel.columns.len();
            let mut resolve_committed =
                |encoded_pk: &EncodedPkKey| -> postberg_engine::Result<Option<Vec<PgValue>>> {
                    let key_row = key_tuple_from_encoded(
                        total_columns,
                        &info.pk_specs,
                        &pk_positions,
                        encoded_pk,
                    )
                    .map_err(to_engine)?;
                    coordinator.resolve_committed_row(&key_row)
                };
            let delta = bf
                .install_delta_with_resolver(attempt, &encode, &mut resolve_committed)
                .map_err(from_exn)?;

            let mut persisted: Option<PartialCoverage> = None;
            bf.publish(|cut, _rows| {
                let cov = publish_backfill_delta(
                    &mut coordinator,
                    &info.pk_specs,
                    &pk_positions,
                    cut,
                    &delta,
                )
                .map_err(to_engine)?;
                persisted = Some(cov);
                Ok(())
            })
            .map_err(from_exn)?;
            // Release already-published chunk rows from RAM so large tables
            // stay O(chunk_size) across arbitrarily many chunks.
            bf.rows.clear();
            let cov =
                persisted.ok_or_raise(|| CliError::new("missing published partial coverage"))?;
            // Never acknowledge past the global checkpoint frontier so sibling
            // already-serving tables retain all WAL they have not yet consumed.
            rt.block_on(pg.acknowledge(safe_wal_ack()))
                .map_err(from_exn)?;
            chunk_index += 1;

            match outcome.window_high {
                PgWindowHigh::PlusInfinity => {
                    ensure!(
                        cov.complete,
                        CliError::new("EOF chunk must mark coverage complete")
                    );
                    cp.complete_initial_backfill(binding_id.clone(), cov.committed_cut_lsn)
                        .map_err(from_exn)?;
                    rt.block_on(pg.acknowledge(safe_wal_ack()))
                        .map_err(from_exn)?;
                    println!(
                        "backfill ok: table={}.{} chunks={} rows={} complete=true cut_lsn={} snapshot={}",
                        quote_ident(&source.namespace),
                        quote_ident(&table),
                        chunk_index,
                        total_rows,
                        cov.committed_cut_lsn,
                        coordinator.state().id
                    );
                    break;
                }
                PgWindowHigh::Finite(last_pk) => {
                    cursor_values = Some(decode_pk_v1(&info.pk_specs, &last_pk).map_err(from_exn)?);
                }
            }
        }
    }
    cp.drain().map_err(from_exn)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use postberg_engine::checkpoint::Binding;
    use postberg_engine::checkpoint::SlotIncarnation;
    use postberg_engine::checkpoint::SourceRelationIncarnation;
    use postberg_iceberg::IcebergCatalog;
    use postberg_iceberg::LocalFsCatalog;
    use postberg_iceberg::LocalStore;
    use postberg_iceberg::MemoryStore;
    use postberg_iceberg::RestCatalog;
    use postberg_index::LsmPkIndex;
    use postberg_pg::PkColumnType;
    use postberg_pg::SlotObservation;

    use super::*;

    fn test_slot(tables: &[(&str, u32)]) -> SlotIncarnation {
        SlotIncarnation {
            source_system_id: "sys-1".into(),
            database_oid: 1,
            slot_name: "slot".into(),
            plugin: "pgoutput".into(),
            publication_name: "pub".into(),
            publication_epoch: 1,
            timeline_id: 1,
            timeline_divergence_lsn: None,
            tables: tables.iter().map(|(k, v)| ((*k).into(), *v)).collect(),
            attributes: Default::default(),
            created_at: 1,
            creation_consistent_point_lsn: 10,
        }
    }

    #[test]
    fn publish_backfill_delta_commits_atomically_with_wal_updates_and_deletes() -> Result<()> {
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
                    attnum: 0,
                    initial_default: None,
                },
                Column {
                    id: 2,
                    name: "val".into(),
                    oid: 25,
                    typmod: -1,
                    key: false,
                    attnum: 0,
                    initial_default: None,
                },
            ],
            attnum_field_ids: Default::default(),
            relfilenode: None,
            pk_attnums: Vec::new(),
        };
        let store = Arc::new(MemoryStore::default());
        let slot = test_slot(&[("bf_tbl", 42)]);
        let cp = Checkpoint::acquire_after_drain(store, &slot, 1).map_err(from_exn)?;
        // Pre-prepare empty table metadata so we can bind its table-uuid into the checkpoint.
        let init_c = Coordinator::open(cat.clone(), idx.clone(), Some(rel.clone()), "slot", 3)
            .map_err(from_exn)?;
        let table_uuid = cat.metadata().map_err(from_exn)?["table-uuid"]
            .as_str()
            .unwrap()
            .to_owned();
        drop(init_c);

        let binding = Binding {
            source_relation_incarnation: SourceRelationIncarnation {
                source_system_id: slot.source_system_id.clone(),
                database_oid: slot.database_oid,
                table_oid: 42,
                topology_generation: 1,
            },
            membership_epoch: 1,
            destination_catalog_id: "bf_tbl".into(),
            table_uuid,
            target_ref: "main".into(),
            destination_generation: 1,
            activation_id: "initial".into(),
        };
        let building_cp = cp
            .begin_initial_backfill(binding.clone(), 10)
            .map_err(from_exn)?;
        let mut coordinator =
            Coordinator::open_managed(cat.clone(), idx, Some(rel), "slot", 3, cp.clone(), binding)
                .map_err(from_exn)?;
        let pk_specs = vec![PkColumnSpec {
            name: "id".into(),
            ty: PkColumnType::Int4,
        }];
        let pk_positions = vec![0usize];
        let encode = |row: &[PgValue]| -> postberg_engine::Result<EncodedPkKey> {
            Ok(EncodedPkKey(
                encode_pk_v1(&pk_specs, &row[..1]).map_err(to_engine)?,
            ))
        };
        let initial_desc = PartialCoverageDescriptor::from(building_cp.partial_coverage.unwrap());
        let mut bf =
            Backfill::recover(DurableCursor(initial_desc), BTreeMap::new()).map_err(from_exn)?;

        for (chunk_idx, range, eof, lsn) in
            [(0u64, 1..=50i32, false, 100u64), (1, 51..=100, true, 200)]
        {
            let mut attempt = Attempt::register(
                coordinator.binding_id(),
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
            // During chunk 1 (rows 51..=100), simulate concurrent WAL updating previously
            // scanned prefix key 10 and deleting previously scanned prefix key 20!
            if chunk_idx == 1 {
                let pk10 = EncodedPkKey(encode_pk_v1(&pk_specs, &[PgValue::I32(10)]).unwrap());
                let pk20 = EncodedPkKey(encode_pk_v1(&pk_specs, &[PgValue::I32(20)]).unwrap());
                let wal_tx = BackfillTransaction {
                    end_lsn: Lsn(lsn - 5),
                    changes: vec![
                        BackfillChange::Update {
                            old_pk: pk10,
                            before: None,
                            after: vec![PgValue::I32(10), PgValue::Text("updated-10".into())],
                        },
                        BackfillChange::Delete(pk20),
                    ],
                };
                attempt.hold(&wal_tx).map_err(from_exn)?;
            }
            assert!(attempt.signal(&aid, Signal::High(Lsn(lsn))));
            let delta = bf.install_delta(attempt, &encode).map_err(from_exn)?;
            bf.publish(|cut, _rows| {
                let cov =
                    publish_backfill_delta(&mut coordinator, &pk_specs, &pk_positions, cut, &delta)
                        .map_err(to_engine)?;
                assert_eq!(cov.complete, eof);
                Ok(())
            })
            .map_err(from_exn)?;
            // Checkpoint table coverage MUST advance atomically with the Iceberg snapshot.
            let stored = cp.table(&coordinator.binding_id()).unwrap();
            assert_eq!(stored.last_snapshot_id, coordinator.state().id);
            assert_eq!(stored.partial_coverage.as_ref().unwrap().complete, eof);
            assert_eq!(
                stored.partial_coverage.as_ref().unwrap().committed_cut_lsn,
                lsn
            );
        }

        cp.complete_initial_backfill(coordinator.binding_id(), 200)
            .map_err(from_exn)?;
        assert!(
            cp.table(&coordinator.binding_id())
                .unwrap()
                .generation
                .is_none()
        );

        // Verify live queryable rows: 100 scanned - 1 deleted (id=20) = 99 live rows,
        // and id=10 reflects the concurrent WAL update!
        let live = coordinator.live().map_err(from_exn)?;
        assert_eq!(live.len(), 99);
        let has_updated_10 = live
            .values()
            .any(|r| r == &vec![PgValue::I32(10), PgValue::Text("updated-10".into())]);
        let has_deleted_20 = live.values().any(|r| r[0] == PgValue::I32(20));
        assert!(has_updated_10, "prefix WAL update to id=10 must be visible");
        assert!(
            !has_deleted_20,
            "prefix WAL delete of id=20 must be applied"
        );
        Ok(())
    }

    #[test]
    fn checkpoint_onboard_tables_adds_new_table_without_weakening_verify_slot() -> Result<()> {
        let store = Arc::new(MemoryStore::default());
        let initial = test_slot(&[("alpha", 1)]);
        let cp = Checkpoint::acquire_after_drain(store.clone(), &initial, 1).map_err(from_exn)?;

        let obs = SlotObservation {
            confirmed: 10,
            restart: Some(10),
            wal_status: Some("reserved".into()),
            invalidation_reason: None,
            safe_wal_size: None,
        };
        let mut expanded = test_slot(&[("alpha", 1), ("beta", 2)]);
        // Ordinary verify_slot must reject the expanded membership until onboarded.
        assert!(Checkpoint::verify_slot(&*store, Some(&obs), &mut expanded).is_err());

        // Fenced onboarding adds `beta` atomically while preserving existing lineage.
        let added = cp.onboard_tables(&obs, &mut expanded).map_err(from_exn)?;
        assert_eq!(added, vec!["beta"]);

        // Now verify_slot succeeds for the expanded membership.
        assert!(Checkpoint::verify_slot(&*store, Some(&obs), &mut expanded).map_err(from_exn)?);

        // Altering an existing table OID or recreating the slot must still fail closed.
        let mut bad_oid = test_slot(&[("alpha", 999), ("beta", 2)]);
        assert!(cp.onboard_tables(&obs, &mut bad_oid).is_err());
        assert!(Checkpoint::verify_slot(&*store, Some(&obs), &mut bad_oid).is_err());
        Ok(())
    }

    #[test]
    fn open_initial_backfill_resolves_table_uuid_and_preserves_serving_sibling() -> Result<()> {
        let dir = tempfile::tempdir().map_err(failure)?;
        let spool = dir.path().join("spool");
        std::fs::create_dir_all(&spool).map_err(failure)?;

        // 1. Bootstrap serving table `seed_t0` (oid=1) at frontier LSN 100.
        let seed_cat = Arc::new(LocalFsCatalog::new(dir.path().join("seed_t0")).map_err(from_exn)?);
        let seed_idx = Arc::new(LsmPkIndex::open(dir.path().join("seed_idx")).map_err(from_exn)?);
        let seed_rel = Relation {
            id: 1,
            namespace: "public".into(),
            name: "seed_t0".into(),
            identity: b'd',
            columns: vec![
                Column {
                    id: 1,
                    name: "id".into(),
                    oid: 23,
                    typmod: -1,
                    key: true,
                    attnum: 0,
                    initial_default: None,
                },
                Column {
                    id: 2,
                    name: "val".into(),
                    oid: 25,
                    typmod: -1,
                    key: false,
                    attnum: 0,
                    initial_default: None,
                },
            ],
            attnum_field_ids: Default::default(),
            relfilenode: None,
            pk_attnums: Vec::new(),
        };
        let store = Arc::new(MemoryStore::default());
        let initial_slot = test_slot(&[("seed_t0", 1)]);
        let cp =
            Checkpoint::acquire_after_drain(store.clone(), &initial_slot, 1).map_err(from_exn)?;
        let seed_binding = Binding {
            source_relation_incarnation: SourceRelationIncarnation {
                source_system_id: initial_slot.source_system_id.clone(),
                database_oid: initial_slot.database_oid,
                table_oid: 1,
                topology_generation: 1,
            },
            membership_epoch: 1,
            destination_catalog_id: "seed_t0".into(),
            table_uuid: String::new(),
            target_ref: "main".into(),
            destination_generation: 1,
            activation_id: "initial".into(),
        };
        let mut seed_coord = Coordinator::open_managed(
            seed_cat.clone(),
            seed_idx,
            Some(seed_rel),
            "slot",
            3,
            cp.clone(),
            seed_binding,
        )
        .map_err(from_exn)?;
        seed_coord
            .insert(vec![PgValue::I32(1), PgValue::Text("seed-row".into())])
            .map_err(from_exn)?;
        seed_coord.flush(100, Crash::None).map_err(from_exn)?;
        let seed_snap = seed_coord.state().id;
        cp.checkpoint_only(
            100,
            std::collections::BTreeMap::from([(
                seed_coord.binding_id(),
                seed_coord.published_batch_id(),
            )]),
        )
        .map_err(from_exn)?;
        assert!(
            cp.table(&seed_coord.binding_id())
                .unwrap()
                .is_serving_complete()
        );

        // 2. Pure-addition onboard `bf_live` (oid=2) onto the serving checkpoint.
        let obs = SlotObservation {
            confirmed: 100,
            restart: Some(100),
            wal_status: Some("reserved".into()),
            invalidation_reason: None,
            safe_wal_size: None,
        };
        let mut expanded = test_slot(&[("seed_t0", 1), ("bf_live", 2)]);
        let added = cp.onboard_tables(&obs, &mut expanded).map_err(from_exn)?;
        assert_eq!(added, vec!["bf_live"]);
        // Crash right after `onboard_tables` at non-zero watermark (BEFORE
        // `open_initial_backfill_with_spool` runs) MUST STILL pass `verify_slot`!
        assert!(
            Checkpoint::verify_slot(&*store, Some(&obs), &mut expanded).map_err(from_exn)?,
            "checkpoint must pass verify_slot immediately after non-zero watermark onboard_tables"
        );
        let placeholder = cp.table("2:1").expect("atomic onboarding placeholder");
        assert!(placeholder.is_initial_building());
        assert_eq!(placeholder.required_lsn(), 100);

        // 3. Open `bf_live` with an empty `table_uuid` (just like `Config::binding`) via
        // `open_initial_backfill_with_spool`; it must prepare the catalog, populate the real
        // `table-uuid`, and register `Building` without touching `seed_t0`.
        let bf_cat = Arc::new(LocalFsCatalog::new(dir.path().join("bf_live")).map_err(from_exn)?);
        let bf_idx = Arc::new(LsmPkIndex::open(dir.path().join("bf_idx")).map_err(from_exn)?);
        let bf_rel = Relation {
            id: 2,
            namespace: "public".into(),
            name: "bf_live".into(),
            identity: b'd',
            columns: vec![
                Column {
                    id: 1,
                    name: "id".into(),
                    oid: 23,
                    typmod: -1,
                    key: true,
                    attnum: 0,
                    initial_default: None,
                },
                Column {
                    id: 2,
                    name: "val".into(),
                    oid: 25,
                    typmod: -1,
                    key: false,
                    attnum: 0,
                    initial_default: None,
                },
            ],
            attnum_field_ids: Default::default(),
            relfilenode: None,
            pk_attnums: Vec::new(),
        };
        let bf_binding = Binding {
            source_relation_incarnation: SourceRelationIncarnation {
                source_system_id: expanded.source_system_id.clone(),
                database_oid: expanded.database_oid,
                table_oid: 2,
                topology_generation: 1,
            },
            membership_epoch: 1,
            destination_catalog_id: "bf_live".into(),
            table_uuid: String::new(),
            target_ref: "main".into(),
            destination_generation: 1,
            activation_id: "initial".into(),
        };
        let (mut bf_coord, bf_cp) = Coordinator::open_initial_backfill_with_spool(
            bf_cat.clone(),
            bf_idx,
            Some(bf_rel),
            "slot",
            3,
            cp.clone(),
            bf_binding,
            100,
            None,
        )
        .map_err(from_exn)?;
        assert!(!bf_cp.binding.table_uuid.is_empty());
        assert!(bf_cp.is_initial_building());
        // Mid-backfill checkpoint must remain valid for crash-resumption via `verify_slot`.
        assert!(Checkpoint::verify_slot(&*store, Some(&obs), &mut expanded).map_err(from_exn)?);

        // 4. Run 2 chunks with BOTH an inter-window (<= low_lsn) and in-window (> low_lsn)
        // live DML transaction held in `Attempt::hold` so `install_delta` reconciles both
        // without hitting `stale cursor`.
        let pk_specs = vec![PkColumnSpec {
            name: "id".into(),
            ty: PkColumnType::Int4,
        }];
        let pk_positions = vec![0usize];
        let encode = |row: &[PgValue]| -> postberg_engine::Result<EncodedPkKey> {
            Ok(EncodedPkKey(
                encode_pk_v1(&pk_specs, &row[..1]).map_err(to_engine)?,
            ))
        };
        let initial_desc = PartialCoverageDescriptor::from(bf_cp.partial_coverage.unwrap());
        let mut bf =
            Backfill::recover(DurableCursor(initial_desc), BTreeMap::new()).map_err(from_exn)?;

        for (chunk_idx, range, eof, low, high) in [
            (0u64, 1..=25i32, false, 150u64, 170u64),
            (1, 26..=50, true, 210, 230),
        ] {
            let mut attempt = Attempt::register(
                bf_coord.binding_id(),
                1,
                chunk_idx,
                bf.working.clone(),
                &spool,
                1 << 20,
            )
            .map_err(from_exn)?;
            let aid = attempt.id.clone();
            assert!(attempt.signal(&aid, Signal::Low(Lsn(low))));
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
            if chunk_idx == 1 {
                // Inter-window commit (170 < 190 <= low=210) updating prefix key 5:
                let pk5 = EncodedPkKey(encode_pk_v1(&pk_specs, &[PgValue::I32(5)]).unwrap());
                attempt
                    .hold(&BackfillTransaction {
                        end_lsn: Lsn(190),
                        changes: vec![BackfillChange::Update {
                            old_pk: pk5,
                            before: None,
                            after: vec![PgValue::I32(5), PgValue::Text("pre-low-5".into())],
                        }],
                    })
                    .map_err(from_exn)?;
                // In-window commit (210 < 220 <= high=230) deleting prefix key 6 and updating key
                // 30:
                let pk6 = EncodedPkKey(encode_pk_v1(&pk_specs, &[PgValue::I32(6)]).unwrap());
                let pk30 = EncodedPkKey(encode_pk_v1(&pk_specs, &[PgValue::I32(30)]).unwrap());
                attempt
                    .hold(&BackfillTransaction {
                        end_lsn: Lsn(220),
                        changes: vec![
                            BackfillChange::Delete(pk6),
                            BackfillChange::Update {
                                old_pk: pk30,
                                before: None,
                                after: vec![PgValue::I32(30), PgValue::Text("in-win-30".into())],
                            },
                        ],
                    })
                    .map_err(from_exn)?;
            }
            assert!(attempt.signal(&aid, Signal::High(Lsn(high))));
            let delta = bf.install_delta(attempt, &encode).map_err(from_exn)?;
            bf.publish(|cut, _rows| {
                publish_backfill_delta(&mut bf_coord, &pk_specs, &pk_positions, cut, &delta)
                    .map_err(to_engine)?;
                Ok(())
            })
            .map_err(from_exn)?;
            bf.rows.clear();
        }
        cp.complete_initial_backfill(bf_coord.binding_id(), 230)
            .map_err(from_exn)?;

        // `seed_t0` is completely untouched; global frontier remains 100 so `seed_t0`
        // replays WAL 100..230 on next `postberg run` while `bf_live` skips <= 230.
        let seed_stored = cp.table(&seed_coord.binding_id()).unwrap();
        assert_eq!(seed_stored.last_snapshot_id, seed_snap);
        assert_eq!(seed_stored.covered_through_lsn, 100);
        assert!(seed_stored.is_serving_complete());
        assert_eq!(cp.root().checkpointed_lsn, 100);

        let bf_stored = cp.table(&bf_coord.binding_id()).unwrap();
        assert!(bf_stored.is_serving_complete());
        assert_eq!(bf_stored.covered_through_lsn, 230);
        assert!(Checkpoint::verify_slot(&*store, Some(&obs), &mut expanded).map_err(from_exn)?);

        let live = bf_coord.live().map_err(from_exn)?;
        assert_eq!(live.len(), 49);
        assert!(
            live.values()
                .any(|r| r == &vec![PgValue::I32(5), PgValue::Text("pre-low-5".into())])
        );
        assert!(!live.values().any(|r| r[0] == PgValue::I32(6)));
        assert!(
            live.values()
                .any(|r| r == &vec![PgValue::I32(30), PgValue::Text("in-win-30".into())])
        );
        Ok(())
    }

    #[test]
    fn multi_table_fresh_initial_backfill_advances_frontier_only_when_all_tables_complete()
    -> Result<()> {
        let dir = tempfile::tempdir().map_err(failure)?;
        let spool = dir.path().join("spool");
        std::fs::create_dir_all(&spool).map_err(failure)?;
        let store = Arc::new(MemoryStore::default());
        let mut slot = test_slot(&[("t1", 10), ("t2", 20)]);
        slot.creation_consistent_point_lsn = 50;

        // Pre-existing orphaned slot without checkpoint must still fail closed.
        assert!(slot.claim(&*store, 1, true, 16 << 20).is_err());

        // Fresh destination claim without pre-existing slot succeeds.
        slot.claim(&*store, 1, false, 16 << 20).map_err(from_exn)?;
        let cp = Checkpoint::acquire_after_drain(store.clone(), &slot, 1).map_err(from_exn)?;
        assert_eq!(cp.root().checkpointed_lsn, 0);

        let pk_specs = vec![PkColumnSpec {
            name: "id".into(),
            ty: PkColumnType::Int4,
        }];
        let pk_positions = vec![0usize];
        let encode = |row: &[PgValue]| -> postberg_engine::Result<EncodedPkKey> {
            Ok(EncodedPkKey(
                encode_pk_v1(&pk_specs, &row[..1]).map_err(to_engine)?,
            ))
        };

        let finish_table = |name: &str, oid: u32, high_lsn: u64| -> Result<()> {
            let cat = Arc::new(LocalFsCatalog::new(dir.path().join(name)).map_err(from_exn)?);
            let idx = Arc::new(
                LsmPkIndex::open(dir.path().join(format!("{name}_idx"))).map_err(from_exn)?,
            );
            let rel = Relation {
                id: oid,
                namespace: "public".into(),
                name: name.into(),
                identity: b'd',
                columns: vec![Column {
                    id: 1,
                    name: "id".into(),
                    oid: 23,
                    typmod: -1,
                    key: true,
                    attnum: 0,
                    initial_default: None,
                }],
                attnum_field_ids: Default::default(),
                relfilenode: None,
                pk_attnums: Vec::new(),
            };
            let binding = Binding {
                source_relation_incarnation: SourceRelationIncarnation {
                    source_system_id: slot.source_system_id.clone(),
                    database_oid: slot.database_oid,
                    table_oid: oid,
                    topology_generation: 1,
                },
                membership_epoch: 1,
                destination_catalog_id: name.into(),
                table_uuid: String::new(),
                target_ref: "main".into(),
                destination_generation: 1,
                activation_id: "initial".into(),
            };
            let (mut coord, tcp) = Coordinator::open_initial_backfill_with_spool(
                cat,
                idx,
                Some(rel),
                "slot",
                3,
                cp.clone(),
                binding,
                50,
                None,
            )
            .map_err(from_exn)?;
            let mut bf = Backfill::recover(
                DurableCursor(PartialCoverageDescriptor::from(
                    tcp.partial_coverage.unwrap(),
                )),
                BTreeMap::new(),
            )
            .map_err(from_exn)?;
            let mut attempt = Attempt::register(
                coord.binding_id(),
                1,
                0,
                bf.working.clone(),
                &spool,
                1 << 20,
            )
            .map_err(from_exn)?;
            let aid = attempt.id.clone();
            assert!(attempt.signal(&aid, Signal::Low(Lsn(high_lsn - 10))));
            assert!(attempt.signal(
                &aid,
                Signal::Page {
                    rows: vec![vec![PgValue::I32(1)]],
                    eof: true,
                }
            ));
            assert!(attempt.signal(&aid, Signal::High(Lsn(high_lsn))));
            let delta = bf.install_delta(attempt, &encode).map_err(from_exn)?;
            bf.publish(|cut, _rows| {
                publish_backfill_delta(&mut coord, &pk_specs, &pk_positions, cut, &delta)
                    .map_err(to_engine)?;
                Ok(())
            })
            .map_err(from_exn)?;
            cp.complete_initial_backfill(coord.binding_id(), high_lsn)
                .map_err(from_exn)?;
            Ok(())
        };

        // After only `t1` completes, `checkpointed_lsn` MUST stay 0 so `t2` is not orphaned.
        finish_table("t1", 10, 150)?;
        assert_eq!(cp.root().checkpointed_lsn, 0);

        // Once `t2` also completes, `checkpointed_lsn` advances to `min(150, 220) = 150`.
        finish_table("t2", 20, 220)?;
        assert_eq!(cp.root().checkpointed_lsn, 150);

        let obs = SlotObservation {
            confirmed: 150,
            restart: Some(150),
            wal_status: Some("reserved".into()),
            invalidation_reason: None,
            safe_wal_size: None,
        };
        assert!(Checkpoint::verify_slot(&*store, Some(&obs), &mut slot).map_err(from_exn)?);
        Ok(())
    }

    #[test]
    fn remote_http_rest_catalog_bootstrap_runs_outside_tokio_without_blocking_panic() -> Result<()>
    {
        use std::io::Read;
        use std::io::Write;
        use std::net::TcpListener;

        let dir = tempfile::tempdir().map_err(failure)?;
        let table_dir = dir.path().join("warehouse");
        let local_cat = Arc::new(LocalFsCatalog::new(&table_dir).map_err(from_exn)?);
        let rel = Relation {
            id: 7,
            namespace: "public".into(),
            name: "remote_tbl".into(),
            identity: b'd',
            columns: vec![
                Column {
                    id: 1,
                    name: "id".into(),
                    oid: 23,
                    typmod: -1,
                    key: true,
                    attnum: 0,
                    initial_default: None,
                },
                Column {
                    id: 2,
                    name: "v".into(),
                    oid: 25,
                    typmod: -1,
                    key: false,
                    attnum: 0,
                    initial_default: None,
                },
            ],
            attnum_field_ids: Default::default(),
            relfilenode: None,
            pk_attnums: Vec::new(),
        };
        // Pre-initialize empty Iceberg table metadata on LocalFsCatalog so our HTTP mock
        // serves real Iceberg v3 metadata and delegates POST commits to LocalFsCatalog.
        let init_idx = Arc::new(LsmPkIndex::open(dir.path().join("init_idx")).map_err(from_exn)?);
        let _init = Coordinator::open(local_cat.clone(), init_idx, Some(rel.clone()), "slot", 3)
            .map_err(from_exn)?;

        let listener = TcpListener::bind("127.0.0.1:0").map_err(failure)?;
        let addr = listener.local_addr().map_err(failure)?;
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_srv = stop.clone();
        let cat_srv = local_cat.clone();
        let server = std::thread::spawn(move || {
            listener.set_nonblocking(true).unwrap();
            while !stop_srv.load(std::sync::atomic::Ordering::Acquire) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).unwrap();
                        let mut buf = Vec::new();
                        let mut chunk = [0u8; 4096];
                        let mut header_end = None;
                        let mut content_len = 0usize;
                        loop {
                            let n = stream.read(&mut chunk).unwrap_or(0);
                            if n == 0 {
                                break;
                            }
                            buf.extend_from_slice(&chunk[..n]);
                            if header_end.is_none()
                                && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                            {
                                header_end = Some(pos + 4);
                                let hdrs = String::from_utf8_lossy(&buf[..pos]);
                                for line in hdrs.lines() {
                                    if let Some(v) =
                                        line.to_ascii_lowercase().strip_prefix("content-length:")
                                    {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                            if let Some(end) = header_end
                                && buf.len() >= end + content_len
                            {
                                break;
                            }
                        }
                        let is_post = buf.starts_with(b"POST ");
                        if is_post && let Some(end) = header_end {
                            let body: serde_json::Value =
                                serde_json::from_slice(&buf[end..end + content_len]).unwrap();
                            cat_srv.submit(&body).unwrap();
                        }
                        let (meta, loc) = cat_srv.metadata_with_location().unwrap();
                        let resp_body = serde_json::to_vec(&serde_json::json!({
                            "metadata-location": loc.unwrap_or_default(),
                            "metadata": meta,
                        }))
                        .unwrap();
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            resp_body.len()
                        );
                        let _ = stream.write_all(resp.as_bytes());
                        let _ = stream.write_all(&resp_body);
                        let _ = stream.flush();
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        let store = Arc::new(LocalStore::new(&table_dir).map_err(from_exn)?);
        let rest_cat = Arc::new(RestCatalog::new(
            store,
            format!("http://{addr}/v1/namespaces/public/tables"),
            "remote_tbl".into(),
            None,
        ));
        let idx = Arc::new(LsmPkIndex::open(dir.path().join("idx")).map_err(from_exn)?);
        let rt = crate::runtime().map_err(failure)?;

        // Mirror `run()`: Tokio async producer sends COPY chunks over a bounded sync_channel
        // while this OS thread OUTSIDE Tokio performs ALL RestCatalog (`reqwest::blocking`) I/O.
        let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<Vec<PgValue>>>(2);
        std::thread::scope(|scope| -> Result<()> {
            let producer = scope.spawn(|| {
                rt.block_on(async {
                    for chunk in 0..3i32 {
                        let rows: Vec<Vec<PgValue>> = ((chunk * 10)..((chunk + 1) * 10))
                            .map(|id| vec![PgValue::I32(id), PgValue::Text(format!("v-{id}"))])
                            .collect();
                        tx.send(rows).unwrap();
                    }
                });
                drop(tx);
            });
            let c = Coordinator::open(rest_cat.clone(), idx, Some(rel.clone()), "slot", 3)
                .map_err(from_exn)?;
            let mut writer = c.into_bootstrap(50).map_err(from_exn)?;
            while let Ok(rows) = rx.recv() {
                writer.push_chunk(rows).map_err(from_exn)?;
            }
            let (committed, written) = writer.finish(Crash::None).map_err(from_exn)?;
            assert_eq!(written, 30);
            assert_eq!(committed.live().map_err(from_exn)?.len(), 30);
            producer.join().unwrap();
            Ok(())
        })?;

        stop.store(true, std::sync::atomic::Ordering::Release);
        server.join().unwrap();
        Ok(())
    }

    #[test]
    fn open_initial_backfill_returns_reconciled_cursor_after_publish_crashes() -> Result<()> {
        for (idx_case, crash) in [Crash::BeforeCatalog, Crash::AfterCatalog, Crash::AfterIndex]
            .into_iter()
            .enumerate()
        {
            let dir = tempfile::tempdir().map_err(failure)?;
            let store = Arc::new(MemoryStore::default());
            let slot = test_slot(&[("bf_crash", 77)]);
            let cp = Checkpoint::acquire_after_drain(store.clone(), &slot, 1).map_err(from_exn)?;
            let cat = Arc::new(LocalFsCatalog::new(dir.path().join("tbl")).map_err(from_exn)?);
            let idx = Arc::new(LsmPkIndex::open(dir.path().join("idx1")).map_err(from_exn)?);
            let rel = Relation {
                id: 77,
                namespace: "public".into(),
                name: "bf_crash".into(),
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
                        name: "v".into(),
                        oid: 25,
                        typmod: -1,
                        key: false,
                        attnum: 2,
                        initial_default: None,
                    },
                ],
                attnum_field_ids: Default::default(),
                relfilenode: None,
                pk_attnums: Vec::new(),
            };
            let binding = Binding {
                source_relation_incarnation: SourceRelationIncarnation {
                    source_system_id: slot.source_system_id.clone(),
                    database_oid: slot.database_oid,
                    table_oid: 77,
                    topology_generation: 1,
                },
                membership_epoch: 1,
                destination_catalog_id: "bf_crash".into(),
                table_uuid: String::new(),
                target_ref: "main".into(),
                destination_generation: 1,
                activation_id: "initial".into(),
            };
            let pk_specs = vec![PkColumnSpec {
                name: "id".into(),
                ty: PkColumnType::Int4,
            }];
            let pk2 = EncodedPkKey(encode_pk_v1(&pk_specs, &[PgValue::I32(2)]).map_err(from_exn)?);
            let pk3 = EncodedPkKey(encode_pk_v1(&pk_specs, &[PgValue::I32(3)]).map_err(from_exn)?);

            let (mut coord, _tcp1) = Coordinator::open_initial_backfill_with_spool(
                cat.clone(),
                idx,
                Some(rel.clone()),
                "slot",
                3,
                cp.clone(),
                binding.clone(),
                50,
                None,
            )
            .map_err(from_exn)?;

            // Commit chunk 1 cleanly: rows 1 and 2, cursor at pk=2, cut LSN=60.
            coord
                .insert(vec![PgValue::I32(1), PgValue::Text("v1".into())])
                .map_err(from_exn)?;
            coord
                .insert(vec![PgValue::I32(2), PgValue::Text("v2".into())])
                .map_err(from_exn)?;
            let cov1 = PartialCoverage {
                committed_pk: Some(pk2.0.clone()),
                committed_cut_lsn: 60,
                mandatory_future_scan_obligation: true,
                reset_generation: 0,
                membership_epoch: 1,
                complete: false,
            };
            coord
                .flush_with_coverage(60, cov1.clone(), Crash::None)
                .map_err(from_exn)?;

            // Chunk 2 deletes id=1 (via WAL), inserts id=3, advances cursor to pk=3 @ LSN 90,
            // and crashes at `crash` before `cp.finish()` marks the proposal complete.
            coord
                .delete(&vec![PgValue::I32(1), PgValue::Null])
                .map_err(from_exn)?;
            coord
                .insert(vec![PgValue::I32(3), PgValue::Text("v3".into())])
                .map_err(from_exn)?;
            let cov2 = PartialCoverage {
                committed_pk: Some(pk3.0.clone()),
                committed_cut_lsn: 90,
                mandatory_future_scan_obligation: true,
                reset_generation: 0,
                membership_epoch: 1,
                complete: false,
            };
            assert!(
                coord.flush_with_coverage(90, cov2.clone(), crash).is_err(),
                "case {idx_case}: expected injected crash {crash:?}"
            );
            drop(coord);

            // Reopen after crash: `open_initial_backfill_with_spool` MUST return the post-`bind()`
            // reconciled cursor matching durable checkpoint state, never the stale pre-bind cursor.
            let cp2 = Checkpoint::acquire_after_drain(store.clone(), &slot, 2).map_err(from_exn)?;
            let idx2 = Arc::new(LsmPkIndex::open(dir.path().join("idx2")).map_err(from_exn)?);
            let (reopened, reopened_tcp) = Coordinator::open_initial_backfill_with_spool(
                cat.clone(),
                idx2,
                Some(rel.clone()),
                "slot",
                3,
                cp2.clone(),
                binding.clone(),
                50,
                None,
            )
            .map_err(from_exn)?;

            let durable_tcp = cp2
                .table(&reopened_tcp.binding.key())
                .expect("durable table checkpoint after bind");
            assert_eq!(
                reopened_tcp.partial_coverage, durable_tcp.partial_coverage,
                "case {idx_case} ({crash:?}): returned table_cp must reflect post-bind reconciliation"
            );
            let live = reopened.live().map_err(from_exn)?;
            let mut ids: Vec<i32> = live
                .values()
                .map(|r| match r[0] {
                    PgValue::I32(id) => id,
                    ref other => panic!("unexpected pk {other:?}"),
                })
                .collect();
            ids.sort_unstable();
            // `bind()` replays a `Prepared` proposal forward (BeforeCatalog) and finishes
            // reconciliation after catalog/index commit (AfterCatalog/AfterIndex), so every
            // crash point must return `cov2` and live rows `{2, 3}` without resurrecting `id=1`.
            assert_eq!(
                reopened_tcp.partial_coverage.as_ref(),
                Some(&cov2),
                "case {idx_case} ({crash:?}): expected reconciled cursor cov2"
            );
            assert_eq!(
                ids,
                vec![2, 3],
                "case {idx_case} ({crash:?}): deleted id=1 must not be resurrected"
            );
        }
        Ok(())
    }

    #[test]
    fn backfill_wal_decoder_honors_savepoint_aborts_multitable_isolation_and_key_only_toast()
    -> Result<()> {
        use postberg_pg::Datum;
        use postberg_pg::Frame;

        let dir = tempfile::tempdir().map_err(failure)?;
        let spool = dir.path().join("spool");
        std::fs::create_dir_all(&spool).map_err(failure)?;
        let store = Arc::new(MemoryStore::default());
        let slot = test_slot(&[("t_a", 10), ("t_b", 20)]);
        let cp = Checkpoint::acquire_after_drain(store, &slot, 1).map_err(from_exn)?;

        let make_rel = |id: u32, name: &str| Relation {
            id,
            namespace: "public".into(),
            name: name.into(),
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
            attnum_field_ids: Default::default(),
            relfilenode: None,
            pk_attnums: Vec::new(),
        };
        let rel_a = make_rel(10, "t_a");
        let rel_b = make_rel(20, "t_b");
        let pk_specs = vec![PkColumnSpec {
            name: "id".into(),
            ty: PkColumnType::Int4,
        }];
        let pk_positions = vec![0usize];
        let tables = BTreeMap::from([
            (
                10,
                BackfillTableCodec {
                    rel: rel_a.clone(),
                    pk_specs: pk_specs.clone(),
                    pk_positions: pk_positions.clone(),
                },
            ),
            (
                20,
                BackfillTableCodec {
                    rel: rel_b.clone(),
                    pk_specs: pk_specs.clone(),
                    pk_positions: pk_positions.clone(),
                },
            ),
        ]);
        let encode = |row: &[PgValue]| -> postberg_engine::Result<EncodedPkKey> {
            Ok(EncodedPkKey(
                encode_pk_v1(&pk_specs, &row[..1]).map_err(to_engine)?,
            ))
        };

        // 1. Seed table A with published chunk 1 (`id=1, "payload-1"`) and clear `bf_a.rows` to
        //    verify cross-chunk TOAST resolution through `Coordinator::resolve_committed_row`.
        let cat_a = Arc::new(LocalFsCatalog::new(dir.path().join("t_a")).map_err(from_exn)?);
        let idx_a = Arc::new(LsmPkIndex::open(dir.path().join("idx_a")).map_err(from_exn)?);
        let binding_a = Binding {
            source_relation_incarnation: SourceRelationIncarnation {
                source_system_id: slot.source_system_id.clone(),
                database_oid: slot.database_oid,
                table_oid: 10,
                topology_generation: 1,
            },
            membership_epoch: 1,
            destination_catalog_id: "t_a".into(),
            table_uuid: String::new(),
            target_ref: "main".into(),
            destination_generation: 1,
            activation_id: "initial".into(),
        };
        let (mut coord_a, tcp_a) = Coordinator::open_initial_backfill_with_spool(
            cat_a,
            idx_a,
            Some(rel_a.clone()),
            "slot",
            3,
            cp.clone(),
            binding_a,
            10,
            None,
        )
        .map_err(from_exn)?;
        let mut bf_a = Backfill::recover(
            DurableCursor(PartialCoverageDescriptor::from(
                tcp_a.partial_coverage.unwrap(),
            )),
            BTreeMap::new(),
        )
        .map_err(from_exn)?;

        let mut att1 = Attempt::register(
            coord_a.binding_id(),
            1,
            0,
            bf_a.working.clone(),
            &spool,
            1 << 20,
        )
        .map_err(from_exn)?;
        let id1 = att1.id.clone();
        assert!(att1.signal(&id1, Signal::Low(Lsn(20))));
        assert!(att1.signal(
            &id1,
            Signal::Page {
                rows: vec![vec![PgValue::I32(1), PgValue::Text("payload-1".into())]],
                eof: false,
            }
        ));
        assert!(att1.signal(&id1, Signal::High(Lsn(30))));
        let d1 = bf_a.install_delta(att1, &encode).map_err(from_exn)?;
        bf_a.publish(|cut, _rows| {
            publish_backfill_delta(&mut coord_a, &pk_specs, &pk_positions, cut, &d1)
                .map_err(to_engine)?;
            Ok(())
        })
        .map_err(from_exn)?;
        bf_a.rows.clear();

        // 2. Chunk 2 of table A drains a streamed multi-table transaction (top xid=500):
        //    - subxid=501 updates `t_a` key 1 -> 2 with `key_only=true` (`K(1, NULL)`) and
        //      unchanged TOAST payload (must resolve `"payload-1"`, NEVER SQL NULL!).
        //    - subxid=502 deletes `t_a` key 2, then rolls back via `StreamAbort(500, 502)`.
        //    - Meanwhile streamed top xid=600 emits rows for BOTH `t_a` AND `t_b` without
        //      committing yet; it commits later during `t_b`'s drain!
        let mut att2 = Attempt::register(
            coord_a.binding_id(),
            1,
            1,
            bf_a.working.clone(),
            &spool,
            1 << 20,
        )
        .map_err(from_exn)?;
        let id2 = att2.id.clone();
        assert!(att2.signal(&id2, Signal::Low(Lsn(40))));
        assert!(att2.signal(
            &id2,
            Signal::Page {
                rows: vec![vec![PgValue::I32(10), PgValue::Text("p10".into())]],
                eof: true,
            }
        ));
        assert!(att2.signal(&id2, Signal::High(Lsn(80))));

        let mut streamed_xids = StreamedBackfillPool::new(spool.clone(), 1 << 20);
        let mut current = Vec::new();
        let mut active = None;
        let frames_a = vec![
            Frame {
                xid: None,
                event: Event::StreamStart {
                    xid: 500,
                    first: true,
                },
            },
            Frame {
                xid: Some(501),
                event: Event::Update {
                    rel: 10,
                    old: Some(vec![Datum::Text("1".into()), Datum::Null]),
                    key_only: true,
                    new: vec![Datum::Text("2".into()), Datum::Unchanged],
                },
            },
            Frame {
                xid: Some(502),
                event: Event::Delete {
                    rel: 10,
                    old: vec![Datum::Text("2".into()), Datum::Null],
                    key_only: true,
                },
            },
            Frame {
                xid: None,
                event: Event::StreamStop,
            },
            Frame {
                xid: None,
                event: Event::StreamAbort {
                    xid: 500,
                    subxid: 502,
                },
            },
            Frame {
                xid: None,
                event: Event::StreamCommit {
                    xid: 500,
                    lsn: 60,
                    end: 60,
                    time: 0,
                },
            },
            // Multi-table streamed tx 600 starts during `t_a` drain, commits later on `t_b`.
            Frame {
                xid: None,
                event: Event::StreamStart {
                    xid: 600,
                    first: true,
                },
            },
            Frame {
                xid: Some(600),
                event: Event::Insert {
                    rel: 10,
                    new: vec![Datum::Text("999".into()), Datum::Text("from-a".into())],
                },
            },
            Frame {
                xid: Some(600),
                event: Event::Insert {
                    rel: 20,
                    new: vec![Datum::Text("7".into()), Datum::Text("from-b".into())],
                },
            },
            Frame {
                xid: None,
                event: Event::StreamStop,
            },
        ];
        for frame in frames_a {
            apply_backfill_wal_frame(
                frame,
                10,
                &tables,
                30,
                &mut att2,
                &mut streamed_xids,
                &mut current,
                &mut active,
            )?;
        }

        let mut resolve_a =
            |encoded_pk: &EncodedPkKey| -> postberg_engine::Result<Option<Vec<PgValue>>> {
                let key_row = key_tuple_from_encoded(2, &pk_specs, &pk_positions, encoded_pk)
                    .map_err(to_engine)?;
                coord_a.resolve_committed_row(&key_row)
            };
        let d2 = bf_a
            .install_delta_with_resolver(att2, &encode, &mut resolve_a)
            .map_err(from_exn)?;
        bf_a.publish(|cut, _rows| {
            publish_backfill_delta(&mut coord_a, &pk_specs, &pk_positions, cut, &d2)
                .map_err(to_engine)?;
            Ok(())
        })
        .map_err(from_exn)?;

        let live_a = coord_a.live().map_err(from_exn)?;
        let rows_a: BTreeMap<i32, PgValue> = live_a
            .values()
            .map(|r| match r[0] {
                PgValue::I32(id) => (id, r[1].clone()),
                ref other => panic!("unexpected pk {other:?}"),
            })
            .collect();
        assert_eq!(
            rows_a,
            BTreeMap::from([
                (2, PgValue::Text("payload-1".into())),
                (10, PgValue::Text("p10".into())),
            ]),
            "key_only TOAST update must preserve 'payload-1' and rolled-back subxid 502 delete must not apply"
        );

        // 3. Now table B drains and receives `StreamCommit(600)`: it must get ONLY `(7, "from-b")`
        //    and NEVER table A's `(999, "from-a")`!
        let mut bf_b = Backfill::recover(
            DurableCursor(PartialCoverageDescriptor {
                committed_pk: None,
                committed_cut_lsn: Lsn(10),
                mandatory_future_scan_obligation: true,
                reset_generation: 0,
                membership_epoch: 1,
                complete: false,
            }),
            BTreeMap::new(),
        )
        .map_err(from_exn)?;
        let mut att_b =
            Attempt::register("20:1".into(), 1, 0, bf_b.working.clone(), &spool, 1 << 20)
                .map_err(from_exn)?;
        let id_b = att_b.id.clone();
        assert!(att_b.signal(&id_b, Signal::Low(Lsn(50))));
        assert!(att_b.signal(
            &id_b,
            Signal::Page {
                rows: vec![vec![PgValue::I32(1), PgValue::Text("seed-b".into())]],
                eof: true,
            }
        ));
        assert!(att_b.signal(&id_b, Signal::High(Lsn(100))));
        apply_backfill_wal_frame(
            Frame {
                xid: None,
                event: Event::StreamCommit {
                    xid: 600,
                    lsn: 90,
                    end: 90,
                    time: 0,
                },
            },
            20,
            &tables,
            10,
            &mut att_b,
            &mut streamed_xids,
            &mut current,
            &mut active,
        )?;
        let delta_b = bf_b.install_delta(att_b, &encode).map_err(from_exn)?;
        let rows_b: BTreeMap<i32, PgValue> = delta_b
            .upserts
            .values()
            .map(|r| match r.values[0] {
                PgValue::I32(id) => (id, r.values[1].clone()),
                ref other => panic!("unexpected pk {other:?}"),
            })
            .collect();
        assert_eq!(
            rows_b,
            BTreeMap::from([
                (1, PgValue::Text("seed-b".into())),
                (7, PgValue::Text("from-b".into())),
            ]),
            "multi-table streamed tx must route only rel 20 changes to table B without dropping them"
        );
        Ok(())
    }

    #[test]
    fn cursor_literal_sql_supports_exact_temporal_min_ints_uuid_and_bytea() -> Result<()> {
        let spec = ChunkSelectSpec {
            schema: "public".into(),
            table: "events".into(),
            is_partitioned_root: false,
            all_columns: vec![
                "s".into(),
                "i".into(),
                "l".into(),
                "d".into(),
                "ts".into(),
                "tstz".into(),
                "u".into(),
                "b".into(),
            ],
            pk_columns: vec![
                PkColumnSpec {
                    name: "s".into(),
                    ty: PkColumnType::Int2,
                },
                PkColumnSpec {
                    name: "i".into(),
                    ty: PkColumnType::Int4,
                },
                PkColumnSpec {
                    name: "l".into(),
                    ty: PkColumnType::Int8,
                },
                PkColumnSpec {
                    name: "d".into(),
                    ty: PkColumnType::Date,
                },
                PkColumnSpec {
                    name: "ts".into(),
                    ty: PkColumnType::Timestamp,
                },
                PkColumnSpec {
                    name: "tstz".into(),
                    ty: PkColumnType::Timestamptz,
                },
                PkColumnSpec {
                    name: "u".into(),
                    ty: PkColumnType::Uuid,
                },
                PkColumnSpec {
                    name: "b".into(),
                    ty: PkColumnType::Bytea,
                },
            ],
            has_cursor: true,
            chunk_max_rows: 100,
            lock_timeout_ms: 1000,
            statement_timeout_ms: 5000,
        };
        // `10_000_000_000_000_003` exceeds 2^53 (float8 mantissa) and would round to `.000004`
        // under `bigint * INTERVAL '1 microsecond'`.
        let sql = build_cursor_literal_sql(
            &spec,
            Some(&[
                PgValue::I16(i16::MIN),
                PgValue::I32(i32::MIN),
                PgValue::I64(i64::MIN),
                PgValue::Date(-719_528), // 0001-01-01 BC
                PgValue::Timestamp(10_000_000_000_000_003),
                PgValue::Timestamp(-1),
                PgValue::Uuid([0x11; 16]),
                PgValue::Bytes(vec![0xde, 0xad]),
            ]),
        )?;
        assert!(sql.contains("(-32768)::smallint"), "{sql}");
        assert!(sql.contains("(-2147483648)::integer"), "{sql}");
        assert!(sql.contains("(-9223372036854775808)::bigint"), "{sql}");
        assert!(sql.contains("DATE '0001-01-01 BC'"), "{sql}");
        assert!(
            sql.contains("TIMESTAMP '2286-11-20 17:46:40.000003'"),
            "{sql}"
        );
        assert!(
            sql.contains("TIMESTAMPTZ '1969-12-31 23:59:59.999999+00'"),
            "{sql}"
        );
        assert!(
            sql.contains("'11111111-1111-1111-1111-111111111111'::uuid"),
            "{sql}"
        );
        assert!(sql.contains("'\\xdead'::bytea"), "{sql}");
        Ok(())
    }

    #[test]
    fn apply_backfill_wal_frame_injects_schema_barrier_on_same_width_ddl() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let rel = Relation {
            id: 10,
            namespace: "public".into(),
            name: "t".into(),
            identity: b'd',
            columns: vec![
                Column {
                    name: "id".into(),
                    oid: 23,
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
            attnum_field_ids: BTreeMap::new(),
            relfilenode: None,
            pk_attnums: Vec::new(),
        };
        let pk_specs = vec![PkColumnSpec {
            name: "id".into(),
            ty: PkColumnType::Int4,
        }];
        let tables = BTreeMap::from([(
            10,
            BackfillTableCodec {
                rel: rel.clone(),
                pk_specs: pk_specs.clone(),
                pk_positions: vec![0],
            },
        )]);
        let encode = |row: &[PgValue]| -> postberg_engine::Result<EncodedPkKey> {
            Ok(EncodedPkKey(encode_pk_v1(&pk_specs, &row[..1]).unwrap()))
        };

        let mut bf = Backfill::recover(
            DurableCursor(PartialCoverageDescriptor {
                committed_pk: None,
                committed_cut_lsn: Lsn(10),
                mandatory_future_scan_obligation: true,
                reset_generation: 0,
                membership_epoch: 1,
                complete: false,
            }),
            BTreeMap::new(),
        )
        .map_err(from_exn)?;
        let mut att =
            Attempt::register("t:10".into(), 1, 0, bf.working.clone(), dir.path(), 1 << 20)
                .map_err(from_exn)?;
        let id = att.id.clone();
        assert!(att.signal(&id, Signal::Low(Lsn(20))));
        assert!(att.signal(
            &id,
            Signal::Page {
                rows: vec![vec![PgValue::I32(1), PgValue::I32(42)]],
                eof: true,
            }
        ));
        assert!(att.signal(&id, Signal::High(Lsn(50))));

        // Same-width type change on column 2 (`int4` -> `float4`).
        let mut mutated_rel = rel.clone();
        mutated_rel.columns[1].oid = 700; // float4

        let mut streamed_xids = StreamedBackfillPool::new(dir.path().to_path_buf(), 1 << 20);
        let mut current = Vec::new();
        let mut active = None;
        for frame in [
            postberg_pg::Frame {
                xid: None,
                event: Event::Begin {
                    final_lsn: 30,
                    time: 0,
                    xid: 700,
                },
            },
            postberg_pg::Frame {
                xid: None,
                event: Event::Relation(mutated_rel),
            },
            postberg_pg::Frame {
                xid: None,
                event: Event::Commit {
                    lsn: 30,
                    end: 30,
                    time: 0,
                },
            },
        ] {
            apply_backfill_wal_frame(
                frame,
                10,
                &tables,
                10,
                &mut att,
                &mut streamed_xids,
                &mut current,
                &mut active,
            )?;
        }
        let err = bf
            .install_delta(att, &encode)
            .expect_err("incompatible Event::Relation must fail backfill via SchemaBarrier");
        assert!(err.to_string().contains("incompatible DDL"), "{err}");
        Ok(())
    }

    #[test]
    fn resumed_backfill_rejects_pk_reorder_and_legacy_reverse_pk() {
        let make_rel = |pk_attnums: Vec<i16>| Relation {
            id: 42,
            namespace: "public".into(),
            name: "orders".into(),
            identity: b'd',
            columns: vec![
                Column {
                    id: 1,
                    name: "a".into(),
                    oid: 23,
                    typmod: -1,
                    key: true,
                    attnum: 1,
                    initial_default: None,
                },
                Column {
                    id: 2,
                    name: "b".into(),
                    oid: 23,
                    typmod: -1,
                    key: true,
                    attnum: 2,
                    initial_default: None,
                },
            ],
            attnum_field_ids: BTreeMap::new(),
            relfilenode: None,
            pk_attnums,
        };

        let persisted_rev = make_rel(vec![2, 1]);
        let live_rev = make_rel(vec![2, 1]);
        validate_resumed_backfill_relation(&persisted_rev, &live_rev).unwrap();

        // PK reordered from (b, a) -> (a, b) during interrupted backfill must fail closed.
        let live_fwd = make_rel(vec![1, 2]);
        let err_reorder = validate_resumed_backfill_relation(&persisted_rev, &live_fwd)
            .expect_err("PK reorder during resumed backfill must fail closed");
        assert!(
            err_reorder.to_string().contains("primary key"),
            "{err_reorder}"
        );

        // Pre-PR#20 legacy relation (`pk_attnums = []`, decoded in attnum order [a, b]) resumed
        // against a live reverse-attnum PK (b, a) must fail closed.
        let legacy_empty = make_rel(vec![]);
        let err_legacy = validate_resumed_backfill_relation(&legacy_empty, &live_rev)
            .expect_err("legacy empty pk_attnums resumed against reverse PK must fail closed");
        assert!(
            err_legacy.to_string().contains("primary key"),
            "{err_legacy}"
        );
    }

    #[test]
    fn streamed_backfill_tx_spills_within_ram_cap_and_replays_aborted_subxacts() -> Result<()> {
        use postberg_pg::Datum;
        use postberg_pg::Frame;

        let dir = tempfile::tempdir().map_err(failure)?;
        let spool = dir.path().join("spool");
        std::fs::create_dir_all(&spool).map_err(failure)?;

        let rel = Relation {
            id: 10,
            namespace: "public".into(),
            name: "events".into(),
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
            attnum_field_ids: BTreeMap::new(),
            relfilenode: None,
            pk_attnums: vec![1],
        };
        let pk_specs = vec![PkColumnSpec {
            name: "id".into(),
            ty: PkColumnType::Int4,
        }];
        let pk_positions = vec![0usize];
        let encode = |row: &[PgValue]| -> postberg_engine::Result<EncodedPkKey> {
            Ok(EncodedPkKey(
                encode_pk_v1(&pk_specs, std::slice::from_ref(&row[0])).map_err(to_engine)?,
            ))
        };
        let tables = BTreeMap::from([(
            10u32,
            BackfillTableCodec {
                rel,
                pk_specs: pk_specs.clone(),
                pk_positions: pk_positions.clone(),
            },
        )]);

        let mut bf = Backfill::recover(
            DurableCursor(PartialCoverageDescriptor {
                committed_pk: None,
                committed_cut_lsn: Lsn(10),
                mandatory_future_scan_obligation: true,
                reset_generation: 0,
                membership_epoch: 1,
                complete: false,
            }),
            BTreeMap::new(),
        )
        .map_err(from_exn)?;
        let mut att = Attempt::register("10:1".into(), 1, 0, bf.working.clone(), &spool, 1 << 20)
            .map_err(from_exn)?;
        let aid = att.id.clone();
        assert!(att.signal(&aid, Signal::Low(Lsn(20))));
        assert!(att.signal(
            &aid,
            Signal::Page {
                rows: vec![vec![PgValue::I32(1), PgValue::Text("seed".into())]],
                eof: true,
            }
        ));
        assert!(att.signal(&aid, Signal::High(Lsn(100))));

        // Tiny 2 KiB spool threshold forces spilling well before the 400 streamed rows finish.
        let mut pool = StreamedBackfillPool::new(spool.clone(), 2048);
        let mut current = Vec::new();
        let mut active = None;
        let payload = "x".repeat(256);

        apply_backfill_wal_frame(
            Frame {
                xid: None,
                event: Event::StreamStart {
                    xid: 900,
                    first: true,
                },
            },
            10,
            &tables,
            10,
            &mut att,
            &mut pool,
            &mut current,
            &mut active,
        )?;
        for i in 2..=301i32 {
            let sub = if i % 5 == 0 { 901 } else { 900 };
            apply_backfill_wal_frame(
                Frame {
                    xid: Some(sub),
                    event: Event::Insert {
                        rel: 10,
                        new: vec![
                            Datum::Text(i.to_string()),
                            Datum::Text(format!("{payload}-{i}")),
                        ],
                    },
                },
                10,
                &tables,
                10,
                &mut att,
                &mut pool,
                &mut current,
                &mut active,
            )?;
        }
        apply_backfill_wal_frame(
            Frame {
                xid: None,
                event: Event::StreamStop,
            },
            10,
            &tables,
            10,
            &mut att,
            &mut pool,
            &mut current,
            &mut active,
        )?;
        let tx_state = pool.txs.get(&900).expect("streamed tx must be tracked");
        assert!(
            tx_state.spilled.is_some(),
            "large streamed transaction must spill to disk"
        );
        assert_eq!(
            tx_state.ram_bytes, 0,
            "spilled streamed transaction must retain 0 RAM records"
        );

        // Abort subtransaction 901 AFTER spilling, then commit top-level xid 900.
        apply_backfill_wal_frame(
            Frame {
                xid: None,
                event: Event::StreamAbort {
                    xid: 900,
                    subxid: 901,
                },
            },
            10,
            &tables,
            10,
            &mut att,
            &mut pool,
            &mut current,
            &mut active,
        )?;
        apply_backfill_wal_frame(
            Frame {
                xid: None,
                event: Event::StreamCommit {
                    xid: 900,
                    lsn: 80,
                    end: 80,
                    time: 0,
                },
            },
            10,
            &tables,
            10,
            &mut att,
            &mut pool,
            &mut current,
            &mut active,
        )?;
        assert!(pool.txs.is_empty());

        let delta = bf.install_delta(att, &encode).map_err(from_exn)?;
        // Expected: seed row (id=1) + 240 committed rows from 2..=301 (excluding 60 multiples of
        // 5).
        assert_eq!(delta.upserts.len(), 241);
        for i in 2..=301i32 {
            let k = EncodedPkKey(encode_pk_v1(&pk_specs, &[PgValue::I32(i)]).map_err(from_exn)?);
            if i % 5 == 0 {
                assert!(
                    !delta.upserts.contains_key(&k),
                    "aborted subxid 901 row id={i} must be excluded after spill replay"
                );
            } else {
                assert!(
                    delta.upserts.contains_key(&k),
                    "committed row id={i} must survive spill replay"
                );
            }
        }
        Ok(())
    }
}
