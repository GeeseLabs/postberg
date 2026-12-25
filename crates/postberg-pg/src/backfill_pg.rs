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

//! PostgreSQL-side primitives for RFC-0002 M2-D online backfill:
//! strict source equivalence preflight, permanent SyncRep exclusion,
//! `pk_codec_version = 1` validation/encoding, EXPLAIN index-scan checks,
//! `xid8` visibility fences, `postberg.wm` markers, chunk SQL, and temporary
//! bootstrap slot helpers.

use std::collections::HashMap;
use std::collections::HashSet;
use std::future::Future;
use std::time::Duration;

use exn::Exn;
use exn::OptionExt;
use exn::ResultExt;
use exn::bail;
use exn::ensure;
use serde::Deserialize;
use serde::Serialize;
use tokio::time::Instant;
use uuid::Uuid;

use crate::Event;
use crate::PgError;
use crate::PgValue;
use crate::Relation;
use crate::Result;
use crate::lsn_text;
use crate::parse_lsn;

/// Supported primary-key binary codec version (RFC-0002 §5.2).
pub const PK_CODEC_VERSION: u16 = 1;
/// Logical replication message prefix for backfill watermarks (RFC-0002 §5.3).
pub const WATERMARK_PREFIX: &str = "postberg.wm";
/// Default MVCC `xid8` visibility fence timeout (`5s`, RFC-0002 §5.3).
pub const DEFAULT_FENCE_TIMEOUT: Duration = Duration::from_secs(5);
/// Default poll interval inside the MVCC visibility fence.
pub const DEFAULT_FENCE_POLL_INTERVAL: Duration = Duration::from_millis(25);
/// Default per-statement timeout for chunk scans (`5s`, RFC-0002 §5.3).
pub const DEFAULT_CHUNK_STATEMENT_TIMEOUT_MS: u64 = 5_000;
/// Default lock timeout for chunk scans (`1s`, RFC-0002 §5.3).
pub const DEFAULT_CHUNK_LOCK_TIMEOUT_MS: u64 = 1_000;

const OID_BYTEA: u32 = 17;
const OID_INT8: u32 = 20;
const OID_INT2: u32 = 21;
const OID_INT4: u32 = 23;
const OID_TEXT: u32 = 25;
const OID_BPCHAR: u32 = 1042;
const OID_VARCHAR: u32 = 1043;
const OID_DATE: u32 = 1082;
const OID_TIMESTAMP: u32 = 1114;
const OID_TIMESTAMPTZ: u32 = 1184;
const OID_UUID: u32 = 2950;

// ---------------------------------------------------------------------------
// §5.1 Strict Source Equivalence Preflight
// ---------------------------------------------------------------------------

/// PostgreSQL table replica identity mode (`pg_class.relreplident`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplicaIdentity {
    /// `'d'` — primary key columns.
    Default,
    /// `'f'` — all columns.
    Full,
    /// `'i'` — `REPLICA IDENTITY USING INDEX <index_oid>`.
    Index { index_oid: u32 },
    /// `'n'` — no old key emitted.
    Nothing,
}

/// Primary-key index metadata inspected from `pg_index` + `pg_constraint`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrimaryKeyIndexInfo {
    pub index_oid: u32,
    pub indisprimary: bool,
    pub indisvalid: bool,
    pub indisunique: bool,
    pub indimmediate: bool,
    pub condeferrable: bool,
    /// Number of leading key attributes (`pg_index.indnkeyatts`), excluding `INCLUDE`.
    pub indnkeyatts: usize,
    /// Full `pg_index.indkey` array (key attributes followed by `INCLUDE` attributes).
    pub indkey: Vec<i16>,
}

/// Catalog metadata for one live (non-dropped) user column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableColumnMeta {
    pub attnum: i16,
    pub name: String,
    pub type_oid: u32,
    pub typmod: i32,
    /// Empty for regular columns; `'s'` for `GENERATED ALWAYS AS (...) STORED`.
    pub attgenerated: String,
    /// Whether the column's type/storage can produce TOAST `V::Unchanged` pointers.
    pub toast_eligible: bool,
}

/// Declarative partitioning topology metadata for a partitioned root (`relkind = 'p'`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionTopology {
    /// Maximum nesting depth beneath the root (`1` = single-level leaves only; `>= 2` =
    /// multilevel).
    pub max_depth: u32,
    /// Leaf partition OIDs directly attached to the root.
    pub leaf_oids: Vec<u32>,
    /// Monotonic generation or deterministic hash identifying the current partition set.
    pub partition_topology_generation: u64,
    /// Enforced contract prohibiting all direct partition `TRUNCATE` statements (revoked
    /// privileges or `BEFORE TRUNCATE` triggers on every leaf).
    pub direct_partition_truncate_prohibited: bool,
    /// Enforced contract blocking uncontrolled populated `ATTACH PARTITION`.
    pub uncontrolled_populated_attach_blocked: bool,
}

/// Relation kind, inheritance, and partitioning scope metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelationScope {
    pub relid: u32,
    /// `'r'` ordinary table or `'p'` declarative partitioned root.
    pub relkind: char,
    /// True when the relation itself is a partition leaf/sub-partition.
    pub relispartition: bool,
    /// Traditional non-partitioned `pg_inherits` parent OIDs.
    pub legacy_inheritance_parents: Vec<u32>,
    /// Traditional non-partitioned `pg_inherits` child OIDs.
    pub legacy_inheritance_children: Vec<u32>,
    /// Present when `relkind == 'p'`.
    pub partition_topology: Option<PartitionTopology>,
}

/// Publication coverage metadata for the target relation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationCoverage {
    pub pubinsert: bool,
    pub pubupdate: bool,
    pub pubdelete: bool,
    pub pubtruncate: bool,
    pub publish_via_partition_root: bool,
    pub has_row_filter: bool,
    pub has_column_list: bool,
    /// True when `puballtables` or an explicit `pg_publication_rel` entry covers the table.
    pub explicit_or_all_tables: bool,
}

/// Row-level security posture of the replicating role on the target relation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RlsStatus {
    pub relrowsecurity: bool,
    pub relforcerowsecurity: bool,
    pub role_is_superuser: bool,
    pub role_bypassrls: bool,
    pub role_owns_table: bool,
}

/// Complete catalog snapshot inspected by [`validate_source_equivalence`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceEquivalenceInput {
    pub server_version_num: i32,
    pub is_in_recovery: bool,
    pub database_encoding: String,
    pub relation: RelationScope,
    pub replica_identity: ReplicaIdentity,
    pub primary_key: Option<PrimaryKeyIndexInfo>,
    pub columns: Vec<TableColumnMeta>,
    pub publication: PublicationCoverage,
    pub rls: RlsStatus,
    /// True when online backfill permits concurrent primary-key updates.
    pub allow_online_pk_updates: bool,
}

/// Certified source-table facts returned by [`validate_source_equivalence`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidatedSourceTable {
    pub relid: u32,
    pub pk_index_oid: u32,
    /// Canonical primary-key column attnums in index key order (`INCLUDE` excluded).
    pub pk_attnums: Vec<i16>,
    /// Canonical primary-key column names in index key order (`INCLUDE` excluded).
    pub pk_column_names: Vec<String>,
    pub is_partitioned_root: bool,
    pub partition_topology_generation: Option<u64>,
    pub leaf_oids: Vec<u32>,
}

/// Validate strict source equivalence on the primary before backfill activation (RFC-0002 §5.1).
pub fn validate_source_equivalence(input: &SourceEquivalenceInput) -> Result<ValidatedSourceTable> {
    ensure!(
        (140000..180000).contains(&input.server_version_num),
        PgError::new(format!(
            "unsupported PostgreSQL server_version_num {} (expected PG 14-17)",
            input.server_version_num
        ))
    );
    ensure!(
        !input.is_in_recovery,
        PgError::new("hot standby source rejected: backfill preflight must run on the primary")
    );
    ensure!(
        input.database_encoding == "UTF8",
        PgError::new(format!(
            "unsupported database encoding '{}': UTF8 required",
            input.database_encoding
        ))
    );

    // 1. Relation scope: reject legacy inheritance, non-table kinds, multilevel partitioning, and
    //    root materialization over publish_via_partition_root = false.
    let rel = &input.relation;
    ensure!(
        rel.legacy_inheritance_parents.is_empty() && rel.legacy_inheritance_children.is_empty(),
        PgError::new(format!(
            "traditional pg_inherits inheritance is rejected for relation {}",
            rel.relid
        ))
    );
    ensure!(
        !rel.relispartition,
        PgError::new(format!(
            "direct materialization of a partition child (relid {}) is rejected",
            rel.relid
        ))
    );
    let (is_partitioned_root, partition_topology_generation, leaf_oids) = match rel.relkind {
        'r' => (false, None, Vec::new()),
        'p' => {
            ensure!(
                input.publication.publish_via_partition_root,
                PgError::new(
                    "partitioned root materialization requires publish_via_partition_root = true"
                )
            );
            let topo = rel
                .partition_topology
                .as_ref()
                .ok_or_raise(|| PgError::new("missing partition topology for partitioned root"))?;
            ensure!(
                topo.max_depth <= 1,
                PgError::new(format!(
                    "multilevel sub-partitioned hierarchy (depth {}) is rejected in v0.2",
                    topo.max_depth
                ))
            );
            ensure!(
                topo.direct_partition_truncate_prohibited,
                PgError::new(
                    "partitioned root requires enforceable prohibition of all direct partition TRUNCATE statements"
                )
            );
            ensure!(
                topo.uncontrolled_populated_attach_blocked,
                PgError::new(
                    "partitioned root requires blocking uncontrolled populated ATTACH PARTITION"
                )
            );
            (
                true,
                Some(topo.partition_topology_generation),
                topo.leaf_oids.clone(),
            )
        }
        other => bail!(PgError::new(format!(
            "unsupported relkind '{other}' (expected 'r' or 'p')"
        ))),
    };

    // 2. Immediate non-deferrable unique valid primary key, strictly first indnkeyatts columns.
    let pk = input
        .primary_key
        .as_ref()
        .ok_or_raise(|| PgError::new("valid immediate non-deferrable primary key required"))?;
    ensure!(
        pk.indisprimary && pk.indisvalid && pk.indisunique && pk.indimmediate && !pk.condeferrable,
        PgError::new(format!(
            "primary key index {} must satisfy indisprimary && indisvalid && indisunique && indimmediate && !condeferrable",
            pk.index_oid
        ))
    );
    ensure!(
        pk.indnkeyatts > 0 && pk.indnkeyatts <= pk.indkey.len(),
        PgError::new(format!(
            "invalid primary key indnkeyatts {} for indkey len {}",
            pk.indnkeyatts,
            pk.indkey.len()
        ))
    );
    let pk_attnums = pk.indkey[..pk.indnkeyatts].to_vec();
    ensure!(
        pk_attnums.iter().all(|&att| att > 0),
        PgError::new("expression primary keys are not supported")
    );

    let col_by_attnum: HashMap<i16, &TableColumnMeta> =
        input.columns.iter().map(|c| (c.attnum, c)).collect();

    // Reject generated columns both in PK and in replicated projection (omitted by PG 14-17
    // pgoutput).
    let mut pk_column_names = Vec::with_capacity(pk_attnums.len());
    for &att in &pk_attnums {
        let col = col_by_attnum.get(&att).ok_or_raise(|| {
            PgError::new(format!(
                "primary key attnum {att} missing from table columns"
            ))
        })?;
        ensure!(
            col.attgenerated.is_empty(),
            PgError::new(format!(
                "generated column '{}' cannot be part of primary key",
                col.name
            ))
        );
        pk_column_names.push(col.name.clone());
    }
    for col in &input.columns {
        ensure!(
            col.attgenerated.is_empty(),
            PgError::new(format!(
                "unsupported generated column '{}' (omitted from PG 14-17 pgoutput)",
                col.name
            ))
        );
    }

    // 3. Replica identity validation (R3-P0-04).
    match input.replica_identity {
        ReplicaIdentity::Full | ReplicaIdentity::Default => {}
        ReplicaIdentity::Index { index_oid } => {
            ensure!(
                index_oid == pk.index_oid,
                PgError::new(format!(
                    "REPLICA IDENTITY USING INDEX {index_oid} rejected: must match canonical PK index {}",
                    pk.index_oid
                ))
            );
        }
        ReplicaIdentity::Nothing => {
            bail!(PgError::new("REPLICA IDENTITY NOTHING is rejected"));
        }
    }
    let has_toast = input.columns.iter().any(|c| c.toast_eligible);
    if has_toast && input.allow_online_pk_updates {
        ensure!(
            input.replica_identity == ReplicaIdentity::Full,
            PgError::new(
                "REPLICA IDENTITY FULL is required when TOAST-eligible columns exist and online PK updates are allowed"
            )
        );
    }

    // 4. Publication and RLS parity.
    let pub_cov = &input.publication;
    ensure!(
        pub_cov.pubinsert && pub_cov.pubupdate && pub_cov.pubdelete && pub_cov.pubtruncate,
        PgError::new("publication must cover INSERT, UPDATE, DELETE, and TRUNCATE")
    );
    ensure!(
        !pub_cov.has_row_filter,
        PgError::new("publication row filters are not supported")
    );
    ensure!(
        !pub_cov.has_column_list,
        PgError::new("publication column lists are not supported")
    );
    ensure!(
        pub_cov.explicit_or_all_tables,
        PgError::new("explicit pg_publication_rel membership or FOR ALL TABLES is required")
    );

    let rls = &input.rls;
    let rls_ok = !rls.relrowsecurity
        || (!rls.relforcerowsecurity
            && (rls.role_bypassrls || rls.role_is_superuser || rls.role_owns_table));
    ensure!(
        rls_ok,
        PgError::new(
            "RLS parity violated: require relrowsecurity = false or BYPASSRLS/superuser/owner without FORCE ROW LEVEL SECURITY"
        )
    );

    Ok(ValidatedSourceTable {
        relid: rel.relid,
        pk_index_oid: pk.index_oid,
        pk_attnums,
        pk_column_names,
        is_partitioned_root,
        partition_topology_generation,
        leaf_oids,
    })
}

/// Resolve canonical primary-key column positions inside a `pgoutput` [`Relation`] frame,
/// strictly following [`ValidatedSourceTable::pk_column_names`] (`indkey[..indnkeyatts]`) and
/// never allowing `REPLICA IDENTITY FULL`'s wire `col.key` bitmap or `INCLUDE` columns to expand
/// or reorder the primary key.
pub fn canonical_pk_indices(
    relation: &Relation,
    validated: &ValidatedSourceTable,
) -> Result<Vec<usize>> {
    ensure!(
        !validated.pk_column_names.is_empty(),
        PgError::new("validated source table has empty canonical PK")
    );
    validated
        .pk_column_names
        .iter()
        .map(|pk_name| {
            relation
                .columns
                .iter()
                .position(|c| c.name == *pk_name)
                .ok_or_raise(|| {
                    PgError::new(format!(
                        "canonical PK column '{pk_name}' missing from relation {}.{}",
                        relation.namespace, relation.name
                    ))
                })
        })
        .collect()
}

/// Classification of an observed logical `TRUNCATE` event for a partitioned root (RFC-0002 §5.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TruncateDisposition {
    /// Truncation affects neither the replicated root nor any of its leaves.
    Unrelated,
    /// Truncation includes the replicated root relation and maps to a valid root reset.
    RootReset,
}

/// Enforce the RFC-0002 §5.1 (`R5-P0-01`) contract against every `Event::Truncate`:
/// any truncation affecting any replicated leaf or sub-partition MUST include the root OID.
pub fn validate_partition_truncate(
    root_oid: u32,
    leaf_oids: &[u32],
    intermediate_partition_oids: &[u32],
    truncated_relations: &[u32],
    cascade: bool,
) -> Result<TruncateDisposition> {
    let has_root = truncated_relations.contains(&root_oid);
    let touches_leaf = truncated_relations.iter().any(|r| leaf_oids.contains(r));
    let touches_intermediate = truncated_relations
        .iter()
        .any(|r| intermediate_partition_oids.contains(r));
    if has_root {
        return Ok(TruncateDisposition::RootReset);
    }
    if touches_leaf || touches_intermediate {
        bail!(PgError::new(format!(
            "direct partition TRUNCATE without replicated root {} rejected (cascade={}, relations={:?})",
            root_oid, cascade, truncated_relations
        )));
    }
    Ok(TruncateDisposition::Unrelated)
}

/// Detect uncontrolled populated `ATTACH PARTITION` or unexpected topology drift.
pub fn validate_partition_topology_transition(
    expected_generation: u64,
    observed_generation: u64,
    newly_attached_populated_leaves: &[u32],
    rescan_barrier_active: bool,
) -> Result<()> {
    if !newly_attached_populated_leaves.is_empty() && !rescan_barrier_active {
        bail!(PgError::new(format!(
            "uncontrolled populated ATTACH PARTITION rejected for leaves {:?} (expected generation {}, observed {})",
            newly_attached_populated_leaves, expected_generation, observed_generation
        )));
    }
    if expected_generation != observed_generation && !rescan_barrier_active {
        bail!(PgError::new(format!(
            "partition_topology_generation drifted from {} to {} without a rescan barrier",
            expected_generation, observed_generation
        )));
    }
    Ok(())
}

/// Build the version-gated publication coverage SQL for PG 14 vs PG 15–17 (RFC-0002 §5.1.3).
///
/// Parameters: `$1 = publication_name`, `$2 = schema_name`, `$3 = table_name`.
pub fn publication_coverage_sql(server_version_num: i32) -> Result<&'static str> {
    ensure!(
        (140000..180000).contains(&server_version_num),
        PgError::new(format!(
            "unsupported PostgreSQL server_version_num {server_version_num} (expected PG 14-17)"
        ))
    );
    if server_version_num < 150000 {
        // PG 14 has no row filters (prqual/rowfilter) or column lists (prattrs/attnames).
        Ok(
            "SELECT p.pubinsert, p.pubupdate, p.pubdelete, p.pubtruncate, \
                    p.pubviaroot, false AS has_row_filter, false AS has_column_list, \
                    (p.puballtables OR pr.oid IS NOT NULL) AS explicit_or_all_tables, \
                    c.relrowsecurity, c.relforcerowsecurity, \
                    r.rolsuper, r.rolbypassrls, pg_has_role(c.relowner, 'USAGE') AS role_owns_table \
             FROM pg_publication p \
             JOIN pg_namespace n ON n.nspname = $2 \
             JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = $3 \
             LEFT JOIN pg_publication_rel pr ON pr.prpubid = p.oid AND pr.prrelid = c.oid \
             JOIN pg_roles r ON r.rolname = current_user \
             WHERE p.pubname = $1 AND (p.puballtables OR pr.oid IS NOT NULL)",
        )
    } else {
        // PG 15-17 expose rowfilter & attnames on pg_publication_tables plus prqual & prattrs.
        Ok(
            "SELECT p.pubinsert, p.pubupdate, p.pubdelete, p.pubtruncate, \
                    p.pubviaroot, \
                    (v.rowfilter IS NOT NULL OR pr.prqual IS NOT NULL) AS has_row_filter, \
                    (pr.prattrs IS NOT NULL OR (v.attnames IS NOT NULL AND v.attnames <> cols.names)) AS has_column_list, \
                    (p.puballtables OR pr.oid IS NOT NULL) AS explicit_or_all_tables, \
                    c.relrowsecurity, c.relforcerowsecurity, \
                    r.rolsuper, r.rolbypassrls, pg_has_role(c.relowner, 'USAGE') AS role_owns_table \
             FROM pg_publication p \
             JOIN pg_publication_tables v ON v.pubname = p.pubname \
             JOIN pg_namespace n ON n.nspname = v.schemaname \
             JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = v.tablename \
             LEFT JOIN pg_publication_rel pr ON pr.prpubid = p.oid AND pr.prrelid = c.oid \
             JOIN pg_roles r ON r.rolname = current_user \
             CROSS JOIN LATERAL ( \
                 SELECT array_agg(a.attname ORDER BY a.attnum) AS names \
                 FROM pg_attribute a \
                 WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped \
             ) cols \
             WHERE p.pubname = $1 AND v.schemaname = $2 AND v.tablename = $3",
        )
    }
}

// ---------------------------------------------------------------------------
// §5.1.4 Permanent SyncRep Exclusion
// ---------------------------------------------------------------------------

/// Selection strategy in PostgreSQL's `synchronous_standby_names`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncStandbyMethod {
    First,
    Any,
}

/// One entry inside `synchronous_standby_names`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StandbyCandidate {
    /// Unquoted `*` wildcard matching every `application_name`.
    Wildcard,
    /// Specific `application_name` (PostgreSQL compares case-insensitively).
    Name(String),
}

/// Parsed `synchronous_standby_names` configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncStandbySpec {
    Disabled,
    Configured {
        method: SyncStandbyMethod,
        num_sync: u32,
        standbys: Vec<StandbyCandidate>,
    },
}

impl SyncStandbySpec {
    /// Returns true if `application_name` matches any candidate rule (including `*`).
    pub fn matches_application(&self, application_name: &str) -> bool {
        match self {
            Self::Disabled => false,
            Self::Configured { standbys, .. } => standbys.iter().any(|c| match c {
                StandbyCandidate::Wildcard => true,
                StandbyCandidate::Name(name) => name.eq_ignore_ascii_case(application_name),
            }),
        }
    }
}

/// Parse PostgreSQL `synchronous_standby_names` (supports empty, legacy list,
/// `N (...)`, `FIRST N (...)`, `ANY N (...)`, quoted names, and wildcard `*`).
pub fn parse_synchronous_standby_names(raw: &str) -> Result<SyncStandbySpec> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(SyncStandbySpec::Disabled);
    }

    let bytes = trimmed.as_bytes();
    // Check if there is an unquoted '(' indicating `FIRST N (...)`, `ANY N (...)`, or `N (...)`.
    if let Some(open_idx) = find_unquoted_byte(trimmed, b'(') {
        let header = trimmed[..open_idx].trim();
        ensure!(
            bytes.last() == Some(&b')'),
            PgError::new("malformed synchronous_standby_names: missing closing ')'")
        );
        let inner = &trimmed[open_idx + 1..trimmed.len() - 1];
        let mut parts = header.split_whitespace();
        let first_tok = parts
            .next()
            .ok_or_raise(|| PgError::new("malformed synchronous_standby_names header"))?;
        let (method, num_tok) = if first_tok.eq_ignore_ascii_case("FIRST") {
            (
                SyncStandbyMethod::First,
                parts.next().ok_or_raise(|| {
                    PgError::new("missing sync count after FIRST in synchronous_standby_names")
                })?,
            )
        } else if first_tok.eq_ignore_ascii_case("ANY") {
            (
                SyncStandbyMethod::Any,
                parts.next().ok_or_raise(|| {
                    PgError::new("missing sync count after ANY in synchronous_standby_names")
                })?,
            )
        } else {
            (SyncStandbyMethod::First, first_tok)
        };
        ensure!(
            parts.next().is_none(),
            PgError::new("unexpected extra tokens in synchronous_standby_names header")
        );
        let num_sync = num_tok
            .parse::<u32>()
            .or_raise(|| PgError::new("invalid sync count in synchronous_standby_names"))?;
        ensure!(
            num_sync > 0,
            PgError::new("synchronous_standby_names count must be positive")
        );
        let standbys = parse_standby_list(inner)?;
        return Ok(SyncStandbySpec::Configured {
            method,
            num_sync,
            standbys,
        });
    }

    let standbys = parse_standby_list(trimmed)?;
    Ok(SyncStandbySpec::Configured {
        method: SyncStandbyMethod::First,
        num_sync: 1,
        standbys,
    })
}

fn find_unquoted_byte(s: &str, needle: u8) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut i = 0;
    let mut in_quote = false;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            if in_quote && i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                i += 2;
                continue;
            }
            in_quote = !in_quote;
        } else if !in_quote && bytes[i] == needle {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn parse_standby_list(list: &str) -> Result<Vec<StandbyCandidate>> {
    let mut out = Vec::new();
    let bytes = list.as_bytes();
    let mut i = 0;
    loop {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        ensure!(
            i < bytes.len(),
            PgError::new("empty standby entry in synchronous_standby_names")
        );
        if bytes[i] == b'"' {
            i += 1;
            let mut name = String::new();
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                        name.push('"');
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    let ch = list[i..]
                        .chars()
                        .next()
                        .ok_or_raise(|| PgError::new("invalid UTF-8"))?;
                    name.push(ch);
                    i += ch.len_utf8();
                }
            }
            ensure!(
                closed,
                PgError::new(
                    "unterminated double-quoted standby name in synchronous_standby_names"
                )
            );
            ensure!(
                !name.is_empty(),
                PgError::new("empty quoted standby name in synchronous_standby_names")
            );
            out.push(StandbyCandidate::Name(name));
        } else {
            let start = i;
            while i < bytes.len() && bytes[i] != b',' {
                ensure!(
                    bytes[i] != b'"' && bytes[i] != b'(' && bytes[i] != b')',
                    PgError::new("unexpected character in synchronous_standby_names")
                );
                i += 1;
            }
            let token = list[start..i].trim();
            ensure!(
                !token.is_empty(),
                PgError::new("empty standby entry in synchronous_standby_names")
            );
            if token == "*" {
                out.push(StandbyCandidate::Wildcard);
            } else {
                out.push(StandbyCandidate::Name(token.to_owned()));
            }
        }
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i == bytes.len() {
            break;
        }
        ensure!(
            bytes[i] == b',',
            PgError::new("expected ',' between standby names in synchronous_standby_names")
        );
        i += 1;
    }
    ensure!(
        !out.is_empty(),
        PgError::new("synchronous_standby_names candidate list cannot be empty")
    );
    Ok(out)
}

/// One live walsender observation from `pg_stat_replication` joined with `pg_replication_slots`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatReplicationRow {
    pub pid: i32,
    pub slot_name: Option<String>,
    pub application_name: String,
    pub sync_state: String,
}

/// Validate permanent SyncRep exclusion (RFC-0002 §5.1.4 / `R3-P1-02`).
///
/// Rejects:
/// - Any `synchronous_standby_names` candidate set containing `*` or our `application_name`,
/// - Missing or duplicate walsender match for `(expected_pid, expected_slot_name)`,
/// - Any `sync_state` other than `"async"` (explicitly rejecting `"sync"`, `"quorum"`,
///   `"potential"`).
pub fn validate_syncrep_exclusion(
    synchronous_standby_names: &str,
    application_name: &str,
    expected_pid: i32,
    expected_slot_name: &str,
    rows: &[StatReplicationRow],
) -> Result<()> {
    ensure!(
        !application_name.is_empty(),
        PgError::new("application_name must be set")
    );
    let spec = parse_synchronous_standby_names(synchronous_standby_names)?;
    ensure!(
        !spec.matches_application(application_name),
        PgError::new(format!(
            "Postberg application_name '{application_name}' matches synchronous_standby_names '{synchronous_standby_names}'"
        ))
    );

    let mut matched = rows
        .iter()
        .filter(|r| r.pid == expected_pid && r.slot_name.as_deref() == Some(expected_slot_name));
    let row = matched.next().ok_or_raise(|| {
        PgError::new(format!(
            "live walsender not found in pg_stat_replication for (pid={expected_pid}, slot_name='{expected_slot_name}')"
        ))
    })?;
    ensure!(
        matched.next().is_none(),
        PgError::new(format!(
            "ambiguous pg_stat_replication entries for (pid={expected_pid}, slot_name='{expected_slot_name}')"
        ))
    );
    ensure!(
        !spec.matches_application(&row.application_name),
        PgError::new(format!(
            "live walsender application_name '{}' matches synchronous_standby_names '{synchronous_standby_names}'",
            row.application_name
        ))
    );
    match row.sync_state.as_str() {
        "async" => Ok(()),
        "sync" | "quorum" | "potential" => bail!(PgError::new(format!(
            "SyncRep exclusion violated for (pid={expected_pid}, slot='{expected_slot_name}'): sync_state='{}' is forbidden",
            row.sync_state
        ))),
        other => bail!(PgError::new(format!(
            "unexpected pg_stat_replication.sync_state '{other}' for (pid={expected_pid}, slot='{expected_slot_name}')"
        ))),
    }
}

/// Validate SyncRep exclusion for a standalone SQL connection before a walsender is active
/// (e.g. `postberg preflight` / offline backfill check). Rejects any `synchronous_standby_names`
/// match (including `*`) and any existing matching `pg_stat_replication` row whose `sync_state`
/// is not `"async"`.
pub fn validate_syncrep_config_exclusion(
    synchronous_standby_names: &str,
    application_name: &str,
    expected_slot_name: &str,
    rows: &[StatReplicationRow],
) -> Result<()> {
    ensure!(
        !application_name.is_empty(),
        PgError::new("application_name must be set")
    );
    let spec = parse_synchronous_standby_names(synchronous_standby_names)?;
    ensure!(
        !spec.matches_application(application_name),
        PgError::new(format!(
            "Postberg application_name '{application_name}' matches synchronous_standby_names '{synchronous_standby_names}'"
        ))
    );
    for row in rows {
        let relevant = row.application_name == application_name
            || row.slot_name.as_deref() == Some(expected_slot_name);
        if !relevant {
            continue;
        }
        ensure!(
            !spec.matches_application(&row.application_name),
            PgError::new(format!(
                "live walsender application_name '{}' matches synchronous_standby_names '{synchronous_standby_names}'",
                row.application_name
            ))
        );
        match row.sync_state.as_str() {
            "async" => {}
            "sync" | "quorum" | "potential" => bail!(PgError::new(format!(
                "SyncRep exclusion violated for (pid={}, slot={:?}): sync_state='{}' is forbidden",
                row.pid, row.slot_name, row.sync_state
            ))),
            other => bail!(PgError::new(format!(
                "unexpected pg_stat_replication.sync_state '{other}' for (pid={}, slot={:?})",
                row.pid, row.slot_name
            ))),
        }
    }
    Ok(())
}

/// Validate `pg_logical_emit_message` execute privilege and confirmed logical delivery.
pub fn validate_emit_message_capability(
    has_execute_privilege: bool,
    emitted_lsn: Option<u64>,
    observed_in_stream: bool,
) -> Result<()> {
    ensure!(
        has_execute_privilege,
        PgError::new("missing EXECUTE privilege on pg_logical_emit_message")
    );
    ensure!(
        emitted_lsn.is_some() && observed_in_stream,
        PgError::new(
            "pg_logical_emit_message delivery probe did not observe emitted marker in logical stream"
        )
    );
    Ok(())
}

/// Query PostgreSQL for `pg_logical_emit_message` EXECUTE privilege.
pub async fn verify_emit_message_privilege(client: &tokio_postgres::Client) -> Result<()> {
    let allowed: bool = client
        .query_one(
            "SELECT has_function_privilege(current_user, 'pg_catalog.pg_logical_emit_message(boolean, text, bytea)', 'EXECUTE')",
            &[],
        )
        .await
        .or_raise(|| PgError::new("failed to query pg_logical_emit_message EXECUTE privilege"))?
        .try_get(0)
        .or_raise(|| PgError::new("failed to decode pg_logical_emit_message EXECUTE privilege"))?;
    ensure!(
        allowed,
        PgError::new("current PostgreSQL role lacks EXECUTE privilege on pg_logical_emit_message")
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// §5.2 `pk_codec_version = 1` Allowlist, Order-Preserving Codec, & EXPLAIN
// ---------------------------------------------------------------------------

/// Allowed primary-key column types under `pk_codec_version = 1` (RFC-0002 §5.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PkColumnType {
    Int2,
    Int4,
    Int8,
    Uuid,
    Bytea,
    Date,
    Timestamp,
    Timestamptz,
    Text,
    Varchar,
}

impl PkColumnType {
    /// Map a PostgreSQL type OID to its `pk_codec_version = 1` type, explicitly rejecting `bpchar`.
    pub fn from_oid(oid: u32) -> Result<Self> {
        match oid {
            OID_INT2 => Ok(Self::Int2),
            OID_INT4 => Ok(Self::Int4),
            OID_INT8 => Ok(Self::Int8),
            OID_UUID => Ok(Self::Uuid),
            OID_BYTEA => Ok(Self::Bytea),
            OID_DATE => Ok(Self::Date),
            OID_TIMESTAMP => Ok(Self::Timestamp),
            OID_TIMESTAMPTZ => Ok(Self::Timestamptz),
            OID_TEXT => Ok(Self::Text),
            OID_VARCHAR => Ok(Self::Varchar),
            OID_BPCHAR => bail!(PgError::new(
                "character(n)/bpchar (OID 1042) is explicitly rejected by pk_codec_version=1: blank-padded order ('a ' < E'a\\n') disagrees with binary UTF-8 order"
            )),
            other => bail!(PgError::new(format!(
                "type OID {other} is outside pk_codec_version=1 allowlist"
            ))),
        }
    }

    pub fn requires_c_collation(self) -> bool {
        matches!(self, Self::Text | Self::Varchar)
    }

    pub fn pg_cast_name(self) -> &'static str {
        match self {
            Self::Int2 => "smallint",
            Self::Int4 => "integer",
            Self::Int8 => "bigint",
            Self::Uuid => "uuid",
            Self::Bytea => "bytea",
            Self::Date => "date",
            Self::Timestamp => "timestamp",
            Self::Timestamptz => "timestamptz",
            Self::Text => "text",
            Self::Varchar => "varchar",
        }
    }
}

/// Catalog attributes for one primary-key column used to certify `pk_codec_version = 1`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PkColumnCatalogInfo {
    pub name: String,
    pub type_oid: u32,
    /// Effective index/column collation name (`Some("C")` required for `text`/`varchar`).
    pub collation_name: Option<String>,
    /// True when the collation is deterministic (`pg_collation.collisdeterministic`).
    pub collation_is_deterministic: bool,
    /// True when the index uses the default B-Tree operator class (`opcdefault && amname =
    /// 'btree'`).
    pub is_default_btree_opclass: bool,
    /// True when `pg_index.indoption` sets `DESC`.
    pub is_desc: bool,
}

/// Certified primary-key column specification for `pk_codec_version = 1`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PkColumnSpec {
    pub name: String,
    pub ty: PkColumnType,
}

/// Certify that all primary-key columns satisfy the `pk_codec_version = 1` allowlist (RFC-0002
/// §5.2).
pub fn validate_pk_codec_v1(
    database_encoding: &str,
    pk_columns: &[PkColumnCatalogInfo],
) -> Result<Vec<PkColumnSpec>> {
    ensure!(
        database_encoding == "UTF8",
        PgError::new(format!(
            "pk_codec_version=1 requires UTF8 database encoding, got '{database_encoding}'"
        ))
    );
    ensure!(
        !pk_columns.is_empty(),
        PgError::new("pk_codec_version=1 requires at least one primary-key column")
    );
    let mut specs = Vec::with_capacity(pk_columns.len());
    for col in pk_columns {
        let ty = PkColumnType::from_oid(col.type_oid)
            .or_raise(|| PgError::new(format!("PK column '{}'", col.name)))?;
        ensure!(
            col.is_default_btree_opclass,
            PgError::new(format!(
                "PK column '{}' uses a non-default or non-B-Tree operator class",
                col.name
            ))
        );
        ensure!(
            !col.is_desc,
            PgError::new(format!(
                "PK column '{}' uses DESC sort direction (only ASC is allowed)",
                col.name
            ))
        );
        ensure!(
            col.collation_is_deterministic,
            PgError::new(format!(
                "PK column '{}' uses a nondeterministic collation",
                col.name
            ))
        );
        if ty.requires_c_collation() {
            ensure!(
                col.collation_name.as_deref() == Some("C"),
                PgError::new(format!(
                    "PK column '{}' ({:?}) requires explicit COLLATE \"C\", got {:?}",
                    col.name, ty, col.collation_name
                ))
            );
        }
        specs.push(PkColumnSpec {
            name: col.name.clone(),
            ty,
        });
    }
    Ok(specs)
}

/// Encode a composite primary key into strictly order-preserving `pk_codec_version = 1` bytes.
///
/// Format: leading `0x01` version byte followed by self-delimiting order-preserving components:
/// - Signed integers / `date` / `timestamp(tz)`: sign-bit-flipped big-endian bytes,
/// - `uuid`: raw 16 big-endian bytes,
/// - `bytea` / `text` / `varchar`: `0x00` escaped as `0x00 0xFF`, terminated by `0x00 0x00`.
pub fn encode_pk_v1(specs: &[PkColumnSpec], values: &[PgValue]) -> Result<Vec<u8>> {
    ensure!(!specs.is_empty(), PgError::new("PK spec cannot be empty"));
    ensure!(
        specs.len() == values.len(),
        PgError::new(format!(
            "PK arity mismatch: expected {}, got {}",
            specs.len(),
            values.len()
        ))
    );
    let mut out = Vec::with_capacity(1 + specs.len() * 16);
    out.push(PK_CODEC_VERSION as u8);
    for (spec, val) in specs.iter().zip(values) {
        match (spec.ty, val) {
            (PkColumnType::Int2, PgValue::I16(v)) => {
                out.extend_from_slice(&((*v as u16) ^ 0x8000).to_be_bytes());
            }
            (PkColumnType::Int4, PgValue::I32(v)) => {
                out.extend_from_slice(&((*v as u32) ^ 0x8000_0000).to_be_bytes());
            }
            (PkColumnType::Int8, PgValue::I64(v)) => {
                out.extend_from_slice(&((*v as u64) ^ 0x8000_0000_0000_0000).to_be_bytes());
            }
            (PkColumnType::Date, PgValue::Date(v)) => {
                out.extend_from_slice(&((*v as u32) ^ 0x8000_0000).to_be_bytes());
            }
            (PkColumnType::Timestamp | PkColumnType::Timestamptz, PgValue::Timestamp(v)) => {
                out.extend_from_slice(&((*v as u64) ^ 0x8000_0000_0000_0000).to_be_bytes());
            }
            (PkColumnType::Uuid, PgValue::Uuid(bytes)) => {
                out.extend_from_slice(bytes);
            }
            (PkColumnType::Bytea, PgValue::Bytes(bytes)) => {
                encode_escaped_bytes(bytes, &mut out);
            }
            (PkColumnType::Text | PkColumnType::Varchar, PgValue::Text(s)) => {
                ensure!(
                    !s.as_bytes().contains(&0),
                    PgError::new(format!(
                        "PK text column '{}' cannot contain NUL bytes",
                        spec.name
                    ))
                );
                encode_escaped_bytes(s.as_bytes(), &mut out);
            }
            (_, PgValue::Null | PgValue::Unchanged) => {
                bail!(PgError::new(format!(
                    "PK column '{}' cannot be Null or Unchanged",
                    spec.name
                )));
            }
            (ty, other) => {
                bail!(PgError::new(format!(
                    "PK column '{}' type mismatch: expected {:?}, got {:?}",
                    spec.name, ty, other
                )));
            }
        }
    }
    Ok(out)
}

/// Decode `pk_codec_version = 1` bytes back into typed [`PgValue`] components.
pub fn decode_pk_v1(specs: &[PkColumnSpec], encoded: &[u8]) -> Result<Vec<PgValue>> {
    ensure!(!specs.is_empty(), PgError::new("PK spec cannot be empty"));
    let (&version, mut rest) = encoded
        .split_first()
        .ok_or_raise(|| PgError::new("empty pk_codec_version=1 buffer"))?;
    ensure!(
        u16::from(version) == PK_CODEC_VERSION,
        PgError::new(format!("unsupported pk_codec_version {version}"))
    );
    let mut values = Vec::with_capacity(specs.len());
    for spec in specs {
        let v = match spec.ty {
            PkColumnType::Int2 => {
                let raw = take_fixed::<2>(&mut rest)?;
                PgValue::I16((u16::from_be_bytes(raw) ^ 0x8000) as i16)
            }
            PkColumnType::Int4 => {
                let raw = take_fixed::<4>(&mut rest)?;
                PgValue::I32((u32::from_be_bytes(raw) ^ 0x8000_0000) as i32)
            }
            PkColumnType::Int8 => {
                let raw = take_fixed::<8>(&mut rest)?;
                PgValue::I64((u64::from_be_bytes(raw) ^ 0x8000_0000_0000_0000) as i64)
            }
            PkColumnType::Date => {
                let raw = take_fixed::<4>(&mut rest)?;
                PgValue::Date((u32::from_be_bytes(raw) ^ 0x8000_0000) as i32)
            }
            PkColumnType::Timestamp | PkColumnType::Timestamptz => {
                let raw = take_fixed::<8>(&mut rest)?;
                PgValue::Timestamp((u64::from_be_bytes(raw) ^ 0x8000_0000_0000_0000) as i64)
            }
            PkColumnType::Uuid => PgValue::Uuid(take_fixed::<16>(&mut rest)?),
            PkColumnType::Bytea => PgValue::Bytes(decode_escaped_bytes(&mut rest)?),
            PkColumnType::Text | PkColumnType::Varchar => {
                let raw = decode_escaped_bytes(&mut rest)?;
                ensure!(
                    !raw.contains(&0),
                    PgError::new(format!(
                        "decoded text PK column '{}' contains NUL byte",
                        spec.name
                    ))
                );
                PgValue::Text(
                    String::from_utf8(raw)
                        .or_raise(|| PgError::new("invalid UTF-8 in encoded text PK"))?,
                )
            }
        };
        values.push(v);
    }
    ensure!(
        rest.is_empty(),
        PgError::new("trailing bytes in encoded pk_codec_v1 key")
    );
    Ok(values)
}

fn encode_escaped_bytes(src: &[u8], out: &mut Vec<u8>) {
    for &b in src {
        if b == 0 {
            out.push(0x00);
            out.push(0xFF);
        } else {
            out.push(b);
        }
    }
    out.push(0x00);
    out.push(0x00);
}

fn decode_escaped_bytes(rest: &mut &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < rest.len() {
        if rest[i] == 0 {
            ensure!(
                i + 1 < rest.len(),
                PgError::new("truncated escape sequence in pk_codec_v1")
            );
            match rest[i + 1] {
                0x00 => {
                    *rest = &rest[i + 2..];
                    return Ok(out);
                }
                0xFF => {
                    out.push(0x00);
                    i += 2;
                }
                other => bail!(PgError::new(format!(
                    "invalid escape byte 0x{other:02x} in pk_codec_v1"
                ))),
            }
        } else {
            out.push(rest[i]);
            i += 1;
        }
    }
    bail!(PgError::new(
        "unterminated variable-length field in pk_codec_v1"
    ))
}

fn take_fixed<const N: usize>(rest: &mut &[u8]) -> Result<[u8; N]> {
    let (head, tail) = rest
        .split_at_checked(N)
        .ok_or_raise(|| PgError::new("truncated fixed-width pk_codec_v1 field"))?;
    *rest = tail;
    <[u8; N]>::try_from(head)
        .or_raise(|| PgError::new("invalid fixed-width pk_codec_v1 slice length"))
}

/// Summary of a validated `EXPLAIN` plan confirming forward index-ordered scanning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExplainScanPlan {
    pub index_name: String,
    pub index_only: bool,
}

/// Validate PostgreSQL `EXPLAIN` output (TEXT or JSON) to ensure the chunk query uses a forward
/// `Index Scan` / `Index Only Scan` without falling back to `Seq Scan`, `Bitmap`, or `Sort`
/// (RFC-0002 §5.2).
pub fn validate_explain_index_scan(
    explain_output: &str,
    expected_index_name: Option<&str>,
) -> Result<ExplainScanPlan> {
    let trimmed = explain_output.trim();
    ensure!(!trimmed.is_empty(), PgError::new("empty EXPLAIN output"));

    // Reject forbidden operators in both TEXT and JSON formats.
    const FORBIDDEN: &[&str] = &[
        "Seq Scan",
        "Bitmap Heap Scan",
        "Bitmap Index Scan",
        "Incremental Sort",
        "Index Scan Backward",
        "Index Only Scan Backward",
        "\"Scan Direction\": \"Backward\"",
    ];
    for bad in FORBIDDEN {
        ensure!(
            !trimmed.contains(bad),
            PgError::new(format!(
                "EXPLAIN plan rejected: contains forbidden node '{bad}'"
            ))
        );
    }

    // Check for standalone Sort node (without false-positiving on "Sort Key:" if absent, though
    // "Sort Key:" only appears under Sort / Incremental Sort / Merge Append anyway).
    for line in trimmed.lines() {
        let l = line.trim_start();
        let node = l.strip_prefix("->").map_or(l, str::trim_start);
        ensure!(
            !node.starts_with("Sort ")
                && !node.starts_with("Sort(")
                && !node.contains("\"Node Type\": \"Sort\""),
            PgError::new("EXPLAIN plan rejected: contains Sort fallback")
        );
    }

    // Extract Index Scan / Index Only Scan and index name.
    if let Some(plan) =
        parse_explain_text_index(trimmed).or_else(|| parse_explain_json_index(trimmed))
    {
        if let Some(expected) = expected_index_name {
            ensure!(
                plan.index_name == expected,
                PgError::new(format!(
                    "EXPLAIN used index '{}' instead of required index '{expected}'",
                    plan.index_name
                ))
            );
        }
        return Ok(plan);
    }

    bail!(PgError::new(
        "EXPLAIN plan rejected: no forward Index Scan or Index Only Scan found"
    ))
}

fn parse_explain_text_index(text: &str) -> Option<ExplainScanPlan> {
    for line in text.lines() {
        let l = line.trim_start();
        let node = l.strip_prefix("->").map_or(l, str::trim_start);
        let (index_only, after) = if let Some(rest) = node.strip_prefix("Index Only Scan using ") {
            (true, rest)
        } else if let Some(rest) = node.strip_prefix("Index Scan using ") {
            (false, rest)
        } else {
            continue;
        };
        let index_name = parse_pg_plan_ident(after)?;
        return Some(ExplainScanPlan {
            index_name,
            index_only,
        });
    }
    None
}

fn parse_pg_plan_ident(s: &str) -> Option<String> {
    if let Some(rest) = s.strip_prefix('"') {
        let mut out = String::new();
        let mut chars = rest.chars().peekable();
        while let Some(c) = chars.next() {
            if c == '"' {
                if chars.peek() == Some(&'"') {
                    chars.next();
                    out.push('"');
                } else {
                    return (!out.is_empty()).then_some(out);
                }
            } else {
                out.push(c);
            }
        }
        None
    } else {
        let name = s.split_whitespace().next()?;
        (!name.is_empty()).then(|| name.to_owned())
    }
}

fn parse_explain_json_index(json: &str) -> Option<ExplainScanPlan> {
    let index_only = if json.contains("\"Node Type\": \"Index Only Scan\"") {
        true
    } else if json.contains("\"Node Type\": \"Index Scan\"") {
        false
    } else {
        return None;
    };
    let marker = "\"Index Name\": \"";
    let start = json.find(marker)? + marker.len();
    let rest = &json[start..];
    let end = rest.find('"')?;
    let index_name = rest[..end].to_owned();
    (!index_name.is_empty()).then_some(ExplainScanPlan {
        index_name,
        index_only,
    })
}

// ---------------------------------------------------------------------------
// §5.3 MVCC `xid8` Visibility Fence
// ---------------------------------------------------------------------------

/// Wraparound-free 64-bit PostgreSQL transaction ID (`xid8`, RFC-0002 §5.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Xid8(pub u64);

impl Xid8 {
    pub fn parse(s: &str) -> Result<Self> {
        let raw = s
            .trim()
            .parse::<u64>()
            .or_raise(|| PgError::new("invalid xid8"))?;
        ensure!(raw > 0, PgError::new("xid8 must be positive"));
        Ok(Self(raw))
    }

    /// True once a fresh `READ COMMITTED` snapshot's `xmin` has strictly advanced past `self`.
    pub fn is_fenced_by_xmin(self, snapshot_xmin: Xid8) -> bool {
        snapshot_xmin.0 > self.0
    }
}

/// Configuration for [`run_xid8_visibility_fence`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VisibilityFenceConfig {
    pub fence_timeout: Duration,
    pub poll_interval: Duration,
    pub query_timeout: Duration,
}

impl Default for VisibilityFenceConfig {
    fn default() -> Self {
        Self {
            fence_timeout: DEFAULT_FENCE_TIMEOUT,
            poll_interval: DEFAULT_FENCE_POLL_INTERVAL,
            query_timeout: Duration::from_secs(1),
        }
    }
}

/// Proof that all pre-`LOW` writers (`xid8 < fence_xid`) exited `ProcArray`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VisibilityFenceReceipt {
    pub fence_xid: Xid8,
    pub observed_xmin: Xid8,
    pub polls: u32,
}

/// Backend operations needed to execute an MVCC `xid8` visibility fence.
pub trait VisibilityFenceBackend {
    fn allocate_fence_xid(&mut self) -> impl Future<Output = Result<Xid8>> + Send;
    fn read_snapshot_xmin(&mut self) -> impl Future<Output = Result<Xid8>> + Send;
    fn check_syncrep(&mut self) -> impl Future<Output = Result<()>> + Send;
}

/// Execute the RFC-0002 §5.3 MVCC `xid8` visibility fence with continuous SyncRep re-checks.
pub async fn run_xid8_visibility_fence<B: VisibilityFenceBackend>(
    backend: &mut B,
    config: VisibilityFenceConfig,
) -> Result<VisibilityFenceReceipt> {
    ensure!(
        !config.fence_timeout.is_zero() && !config.poll_interval.is_zero(),
        PgError::new("visibility fence timeouts must be non-zero")
    );
    let deadline = Instant::now() + config.fence_timeout;

    // Verify SyncRep exclusion before allocating fence_xid.
    run_bounded(backend.check_syncrep(), deadline, config.query_timeout)
        .await
        .or_raise(|| PgError::new("SyncRep check failed before fence allocation"))?;

    let fence_xid = run_bounded(backend.allocate_fence_xid(), deadline, config.query_timeout)
        .await
        .or_raise(|| PgError::new("failed to allocate xid8 fence"))?;

    let mut polls = 0u32;
    loop {
        polls += 1;
        // Re-check SyncRep on every poll iteration (catches potential->sync or config reloads).
        run_bounded(backend.check_syncrep(), deadline, config.query_timeout)
            .await
            .or_raise(|| PgError::new("SyncRep exclusion violated during xid8 visibility fence"))?;

        let observed_xmin =
            run_bounded(backend.read_snapshot_xmin(), deadline, config.query_timeout)
                .await
                .or_raise(|| {
                    PgError::new("failed to read pg_snapshot_xmin during visibility fence")
                })?;

        if fence_xid.is_fenced_by_xmin(observed_xmin) {
            return Ok(VisibilityFenceReceipt {
                fence_xid,
                observed_xmin,
                polls,
            });
        }

        let now = Instant::now();
        ensure!(
            now < deadline,
            PgError::new(format!(
                "xid8 visibility fence timed out after {:?} (fence_xid={}, last_xmin={})",
                config.fence_timeout, fence_xid.0, observed_xmin.0
            ))
        );
        let sleep_for = (deadline - now).min(config.poll_interval);
        tokio::time::sleep(sleep_for).await;
        ensure!(
            Instant::now() < deadline,
            PgError::new(format!(
                "xid8 visibility fence timed out after {:?} (fence_xid={}, last_xmin={})",
                config.fence_timeout, fence_xid.0, observed_xmin.0
            ))
        );
    }
}

async fn run_bounded<T>(
    fut: impl Future<Output = Result<T>>,
    deadline: Instant,
    per_op: Duration,
) -> Result<T> {
    let now = Instant::now();
    ensure!(
        now < deadline,
        PgError::new("xid8 visibility fence deadline exceeded")
    );
    let budget = (deadline - now).min(per_op);
    tokio::time::timeout(budget, fut)
        .await
        .or_raise(|| PgError::new("xid8 visibility fence operation timed out"))?
}

/// Live PostgreSQL implementation of [`VisibilityFenceBackend`].
pub struct PgVisibilityFence<'a> {
    pub client: &'a tokio_postgres::Client,
    pub application_name: String,
    /// When `Some(pid)`, requires an active matching walsender `(pid, expected_slot_name)` in
    /// `pg_stat_replication`; when `None`, validates `synchronous_standby_names` and any matching
    /// walsender rows without requiring a live streaming connection.
    pub expected_pid: Option<i32>,
    pub expected_slot_name: String,
}

impl VisibilityFenceBackend for PgVisibilityFence<'_> {
    async fn allocate_fence_xid(&mut self) -> Result<Xid8> {
        self.client
            .batch_execute("BEGIN")
            .await
            .or_raise(|| PgError::new("failed to begin xid8 fence allocation transaction"))?;
        let res = self
            .client
            .query_one("SELECT pg_current_xact_id()::text", &[])
            .await;
        match res {
            Ok(row) => {
                let text: &str = row
                    .try_get(0)
                    .or_raise(|| PgError::new("failed to decode pg_current_xact_id"))?;
                let xid = Xid8::parse(text)?;
                self.client.batch_execute("COMMIT").await.or_raise(|| {
                    PgError::new("failed to commit xid8 fence allocation transaction")
                })?;
                Ok(xid)
            }
            Err(err) => {
                let _ = self.client.batch_execute("ROLLBACK").await;
                Err(Exn::new(err).raise(PgError::new("failed to query pg_current_xact_id")))
            }
        }
    }

    async fn read_snapshot_xmin(&mut self) -> Result<Xid8> {
        let row = self
            .client
            .query_one("SELECT pg_snapshot_xmin(pg_current_snapshot())::text", &[])
            .await
            .or_raise(|| PgError::new("failed to query pg_snapshot_xmin"))?;
        Xid8::parse(
            row.try_get(0)
                .or_raise(|| PgError::new("failed to decode pg_snapshot_xmin"))?,
        )
    }

    async fn check_syncrep(&mut self) -> Result<()> {
        let setting: String = self
            .client
            .query_one("SELECT current_setting('synchronous_standby_names')", &[])
            .await
            .or_raise(|| PgError::new("failed to query synchronous_standby_names"))?
            .try_get(0)
            .or_raise(|| PgError::new("failed to decode synchronous_standby_names"))?;
        let rows = self
            .client
            .query(
                "SELECT r.pid, s.slot_name, r.application_name, r.sync_state \
                 FROM pg_stat_replication r \
                 LEFT JOIN pg_replication_slots s ON s.active_pid = r.pid",
                &[],
            )
            .await
            .or_raise(|| PgError::new("failed to query pg_stat_replication"))?;
        let observed: Vec<StatReplicationRow> = rows
            .into_iter()
            .map(|row| {
                Ok(StatReplicationRow {
                    pid: row
                        .try_get(0)
                        .or_raise(|| PgError::new("failed to decode pg_stat_replication.pid"))?,
                    slot_name: row.try_get(1).or_raise(|| {
                        PgError::new("failed to decode pg_replication_slots.slot_name")
                    })?,
                    application_name: row.try_get(2).or_raise(|| {
                        PgError::new("failed to decode pg_stat_replication.application_name")
                    })?,
                    sync_state: row.try_get(3).or_raise(|| {
                        PgError::new("failed to decode pg_stat_replication.sync_state")
                    })?,
                })
            })
            .collect::<Result<_>>()?;
        if let Some(pid) = self.expected_pid {
            validate_syncrep_exclusion(
                &setting,
                &self.application_name,
                pid,
                &self.expected_slot_name,
                &observed,
            )
        } else {
            validate_syncrep_config_exclusion(
                &setting,
                &self.application_name,
                &self.expected_slot_name,
                &observed,
            )
        }
    }
}

// ---------------------------------------------------------------------------
// §5.3 Non-Transactional `postberg.wm` Watermark Markers
// ---------------------------------------------------------------------------

/// Whether a `postberg.wm` logical message opens (`Low`) or closes (`High`) a chunk window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WatermarkKind {
    Low,
    High,
}

mod uuid_serde {
    use serde::Deserialize;
    use serde::Deserializer;
    use serde::Serializer;
    use uuid::Uuid;

    pub fn serialize<S: Serializer>(id: &Uuid, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.serialize_str(&id.to_string())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Uuid, D::Error> {
        let text = String::deserialize(d)?;
        Uuid::parse_str(&text).map_err(serde::de::Error::custom)
    }
}

/// Non-transactional `postberg.wm` logical message payload bound to an unpredictable
/// `attempt_token`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatermarkMarker {
    pub kind: WatermarkKind,
    #[serde(with = "uuid_serde")]
    pub attempt_token: Uuid,
    pub table_binding_id: String,
    pub backfill_gen: u64,
    pub chunk_index: u64,
}

impl WatermarkMarker {
    const WIRE_VERSION: u8 = 1;

    /// Encode marker into a compact deterministic binary payload for `pg_logical_emit_message`.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let binding = self.table_binding_id.as_bytes();
        ensure!(
            !binding.is_empty() && binding.len() <= u16::MAX as usize,
            PgError::new(format!("invalid table_binding_id length {}", binding.len()))
        );
        let mut out = Vec::with_capacity(1 + 1 + 16 + 8 + 8 + 2 + binding.len());
        out.push(Self::WIRE_VERSION);
        out.push(match self.kind {
            WatermarkKind::Low => 1,
            WatermarkKind::High => 2,
        });
        out.extend_from_slice(self.attempt_token.as_bytes());
        out.extend_from_slice(&self.backfill_gen.to_be_bytes());
        out.extend_from_slice(&self.chunk_index.to_be_bytes());
        out.extend_from_slice(&(binding.len() as u16).to_be_bytes());
        out.extend_from_slice(binding);
        Ok(out)
    }

    /// Decode marker payload from a `postberg.wm` `Event::Message`.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut rest = bytes;
        let [ver] = take_fixed::<1>(&mut rest)?;
        ensure!(
            ver == Self::WIRE_VERSION,
            PgError::new(format!("unsupported watermark marker version {ver}"))
        );
        let [kind_tag] = take_fixed::<1>(&mut rest)?;
        let kind = match kind_tag {
            1 => WatermarkKind::Low,
            2 => WatermarkKind::High,
            other => bail!(PgError::new(format!(
                "invalid watermark marker kind tag {other}"
            ))),
        };
        let attempt_token = Uuid::from_bytes(take_fixed::<16>(&mut rest)?);
        let backfill_gen = u64::from_be_bytes(take_fixed::<8>(&mut rest)?);
        let chunk_index = u64::from_be_bytes(take_fixed::<8>(&mut rest)?);
        let binding_len = u16::from_be_bytes(take_fixed::<2>(&mut rest)?) as usize;
        ensure!(
            binding_len > 0 && rest.len() == binding_len,
            PgError::new("corrupt watermark marker binding length")
        );
        let table_binding_id = String::from_utf8(rest.to_vec())
            .or_raise(|| PgError::new("invalid UTF-8 in table_binding_id"))?;
        Ok(Self {
            kind,
            attempt_token,
            table_binding_id,
            backfill_gen,
            chunk_index,
        })
    }
}

/// Extract a `postberg.wm` [`WatermarkMarker`] from a decoded pgoutput [`Event`].
///
/// - Returns `Ok(None)` for non-`Message` events or messages with another prefix (e.g.
///   `postberg.idle`).
/// - Fails closed if a `postberg.wm` message is unexpectedly marked transactional.
pub fn extract_watermark_marker(event: &Event) -> Result<Option<(u64, WatermarkMarker)>> {
    let Event::Message {
        transactional,
        lsn,
        prefix,
        data,
    } = event
    else {
        return Ok(None);
    };
    if prefix != WATERMARK_PREFIX {
        return Ok(None);
    }
    ensure!(
        !*transactional,
        PgError::new("postberg.wm watermark marker must be non-transactional")
    );
    Ok(Some((*lsn, WatermarkMarker::decode(data)?)))
}

/// Emit a non-transactional `postberg.wm` watermark marker on the primary and return its LSN.
pub async fn emit_watermark_marker(
    client: &tokio_postgres::Client,
    marker: &WatermarkMarker,
) -> Result<u64> {
    let payload = marker.encode()?;
    let row = client
        .query_one(
            "SELECT pg_logical_emit_message(false, $1::text, $2::bytea)::text",
            &[&WATERMARK_PREFIX, &payload],
        )
        .await
        .or_raise(|| PgError::new("failed to emit postberg.wm watermark marker"))?;
    parse_lsn(
        row.try_get(0)
            .or_raise(|| PgError::new("failed to decode emitted watermark LSN"))?,
    )
}

// ---------------------------------------------------------------------------
// §5.3 Fenced Bounded Chunk SELECT SQL & WindowHigh / EOF Semantics
// ---------------------------------------------------------------------------

/// Upper bound of a backfill chunk window (RFC-0002 §5.3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WindowHigh {
    /// Window covers `(working_cursor.pk, pk]`.
    Finite(Vec<u8>),
    /// EOF reached: window covers `(working_cursor.pk, +∞)` (short OR empty final page).
    PlusInfinity,
}

/// Summary of one bounded chunk SQL scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkWindowOutcome {
    pub returned_rows: usize,
    pub returned_bytes: usize,
    pub byte_cap_truncated: bool,
    pub is_eof: bool,
    pub window_high: WindowHigh,
}

/// Compute `is_eof` and `window_high` strictly per RFC-0002 §5.3:
/// `is_eof = returned_rows < chunk_max_rows && !byte_cap_truncated`.
pub fn compute_chunk_window_outcome(
    returned_rows: usize,
    returned_bytes: usize,
    chunk_max_rows: usize,
    byte_cap_truncated: bool,
    last_sql_pk: Option<Vec<u8>>,
) -> Result<ChunkWindowOutcome> {
    ensure!(
        chunk_max_rows > 0,
        PgError::new("chunk_max_rows must be positive")
    );
    let is_eof = returned_rows < chunk_max_rows && !byte_cap_truncated;
    let window_high = if is_eof {
        WindowHigh::PlusInfinity
    } else {
        let pk = last_sql_pk.ok_or_raise(|| {
            PgError::new("non-EOF chunk window must have a defined last_sql_pk (admit >= 1 row)")
        })?;
        WindowHigh::Finite(pk)
    };
    Ok(ChunkWindowOutcome {
        returned_rows,
        returned_bytes,
        byte_cap_truncated,
        is_eof,
        window_high,
    })
}

/// Streaming bounded chunk accumulator that always admits at least 1 full row (handling jumbo rows)
/// and accurately flags `byte_cap_truncated` when an additional row exceeds `chunk_max_bytes`.
#[derive(Debug)]
pub struct ChunkRowCollector<R> {
    chunk_max_rows: usize,
    chunk_max_bytes: usize,
    rows: Vec<R>,
    returned_bytes: usize,
    byte_cap_truncated: bool,
    last_sql_pk: Option<Vec<u8>>,
}

impl<R> ChunkRowCollector<R> {
    pub fn new(chunk_max_rows: usize, chunk_max_bytes: usize) -> Result<Self> {
        ensure!(
            chunk_max_rows > 0,
            PgError::new("chunk_max_rows must be positive")
        );
        ensure!(
            chunk_max_bytes > 0,
            PgError::new("chunk_max_bytes must be positive")
        );
        Ok(Self {
            chunk_max_rows,
            chunk_max_bytes,
            rows: Vec::new(),
            returned_bytes: 0,
            byte_cap_truncated: false,
            last_sql_pk: None,
        })
    }

    /// Attempt to admit the next streamed SQL row.
    ///
    /// Returns `Ok(true)` if admitted, or `Ok(false)` when the chunk reached `chunk_max_rows` or
    /// `chunk_max_bytes` (after at least 1 row has already been admitted).
    pub fn push(&mut self, encoded_pk: Vec<u8>, row: R, row_bytes: usize) -> Result<bool> {
        ensure!(
            !encoded_pk.is_empty(),
            PgError::new("encoded_pk cannot be empty")
        );
        if self.rows.len() >= self.chunk_max_rows {
            return Ok(false);
        }
        // Always admit at least 1 full row even when row_bytes > chunk_max_bytes (jumbo row).
        if !self.rows.is_empty()
            && self.returned_bytes.saturating_add(row_bytes) > self.chunk_max_bytes
        {
            self.byte_cap_truncated = true;
            return Ok(false);
        }
        self.returned_bytes = self.returned_bytes.saturating_add(row_bytes);
        self.last_sql_pk = Some(encoded_pk);
        self.rows.push(row);
        Ok(true)
    }

    /// Finalize the stream into collected rows and their [`ChunkWindowOutcome`].
    pub fn finish(self) -> Result<(Vec<R>, ChunkWindowOutcome)> {
        let outcome = compute_chunk_window_outcome(
            self.rows.len(),
            self.returned_bytes,
            self.chunk_max_rows,
            self.byte_cap_truncated,
            self.last_sql_pk,
        )?;
        Ok((self.rows, outcome))
    }
}

/// Specification for constructing a fenced bounded chunk `SELECT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkSelectSpec {
    pub schema: String,
    pub table: String,
    pub is_partitioned_root: bool,
    pub all_columns: Vec<String>,
    pub pk_columns: Vec<PkColumnSpec>,
    pub has_cursor: bool,
    pub chunk_max_rows: usize,
    pub lock_timeout_ms: u64,
    pub statement_timeout_ms: u64,
}

/// Generated chunk SQL and per-transaction timeout setup statements.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkSqlQuery {
    pub setup_sql: String,
    pub select_sql: String,
    pub explain_sql: String,
}

/// Build the fenced bounded chunk `SELECT` SQL and its `EXPLAIN` probe (RFC-0002 §5.3).
///
/// When `has_cursor` is true, parameters `$1..=$N` correspond to the `N` primary-key columns of
/// `working_cursor.pk`, followed by `LIMIT` as an integer literal.
pub fn build_chunk_select_sql(spec: &ChunkSelectSpec) -> Result<ChunkSqlQuery> {
    ensure!(
        !spec.schema.is_empty(),
        PgError::new("schema cannot be empty")
    );
    ensure!(
        !spec.table.is_empty(),
        PgError::new("table cannot be empty")
    );
    ensure!(
        !spec.all_columns.is_empty(),
        PgError::new("all_columns cannot be empty")
    );
    ensure!(
        !spec.pk_columns.is_empty(),
        PgError::new("pk_columns cannot be empty")
    );
    ensure!(
        spec.chunk_max_rows > 0,
        PgError::new("chunk_max_rows must be positive")
    );
    ensure!(
        spec.lock_timeout_ms > 0,
        PgError::new("lock_timeout_ms must be positive")
    );
    ensure!(
        spec.statement_timeout_ms > 0,
        PgError::new("statement_timeout_ms must be positive")
    );

    let mut seen_cols = HashSet::new();
    for c in &spec.all_columns {
        ensure!(!c.is_empty(), PgError::new("column name cannot be empty"));
        ensure!(
            seen_cols.insert(c.as_str()),
            PgError::new(format!("duplicate column '{c}'"))
        );
    }
    for pk in &spec.pk_columns {
        ensure!(
            seen_cols.contains(pk.name.as_str()),
            PgError::new(format!("PK column '{}' missing from all_columns", pk.name))
        );
    }

    let select_list = spec
        .all_columns
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ");

    let from_clause = if spec.is_partitioned_root {
        format!("{}.{}", quote_ident(&spec.schema), quote_ident(&spec.table))
    } else {
        format!(
            "ONLY {}.{}",
            quote_ident(&spec.schema),
            quote_ident(&spec.table)
        )
    };

    let order_by = spec
        .pk_columns
        .iter()
        .map(|pk| {
            if pk.ty.requires_c_collation() {
                format!("{} COLLATE \"C\" ASC", quote_ident(&pk.name))
            } else {
                format!("{} ASC", quote_ident(&pk.name))
            }
        })
        .collect::<Vec<_>>()
        .join(", ");

    let where_clause = if spec.has_cursor {
        let lhs = spec
            .pk_columns
            .iter()
            .map(|pk| {
                if pk.ty.requires_c_collation() {
                    format!("{} COLLATE \"C\"", quote_ident(&pk.name))
                } else {
                    quote_ident(&pk.name)
                }
            })
            .collect::<Vec<_>>();
        let rhs = spec
            .pk_columns
            .iter()
            .enumerate()
            .map(|(idx, pk)| {
                let n = idx + 1;
                if pk.ty.requires_c_collation() {
                    format!("${n}::{} COLLATE \"C\"", pk.ty.pg_cast_name())
                } else {
                    format!("${n}::{}", pk.ty.pg_cast_name())
                }
            })
            .collect::<Vec<_>>();
        if spec.pk_columns.len() == 1 {
            format!(" WHERE {} > {}", lhs[0], rhs[0])
        } else {
            format!(" WHERE ({}) > ({})", lhs.join(", "), rhs.join(", "))
        }
    } else {
        String::new()
    };

    let setup_sql = format!(
        "SET LOCAL lock_timeout = '{}ms'; SET LOCAL statement_timeout = '{}ms'; SET LOCAL row_security = off;",
        spec.lock_timeout_ms, spec.statement_timeout_ms
    );
    let select_sql = format!(
        "SELECT {select_list} FROM {from_clause}{where_clause} ORDER BY {order_by} LIMIT {}",
        spec.chunk_max_rows
    );
    let explain_sql = format!("EXPLAIN (FORMAT TEXT) {select_sql}");

    Ok(ChunkSqlQuery {
        setup_sql,
        select_sql,
        explain_sql,
    })
}

/// Execute `EXPLAIN (FORMAT TEXT)` on PostgreSQL for a chunk query and validate that it uses a
/// forward `Index Scan` / `Index Only Scan` without `Seq Scan` or `Sort` fallback.
pub async fn verify_chunk_index_scan(
    client: &tokio_postgres::Client,
    query: &ChunkSqlQuery,
    params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    expected_index_name: Option<&str>,
) -> Result<ExplainScanPlan> {
    let rows = client
        .query(&query.explain_sql, params)
        .await
        .or_raise(|| PgError::new("failed to execute EXPLAIN for chunk query"))?;
    let plan = rows
        .iter()
        .map(|row| {
            row.try_get::<_, &str>(0)
                .or_raise(|| PgError::new("failed to decode EXPLAIN plan line"))
        })
        .collect::<Result<Vec<_>>>()?
        .join("\n");
    validate_explain_index_scan(&plan, expected_index_name)
}

/// Safely quote a PostgreSQL identifier (`"..."` with doubled embedded quotes).
pub fn quote_ident(ident: &str) -> String {
    let mut out = String::with_capacity(ident.len() + 2);
    out.push('"');
    for ch in ident.chars() {
        if ch == '"' {
            out.push('"');
        }
        out.push(ch);
    }
    out.push('"');
    out
}

// ---------------------------------------------------------------------------
// §5.2 Temporary Bootstrap Slot SQL Helpers (`R4-P1-02`)
// ---------------------------------------------------------------------------

fn validate_simple_ident(name: &str, label: &str) -> Result<()> {
    ensure!(
        !name.is_empty()
            && name.len() <= 63
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'),
        PgError::new(format!(
            "invalid {label} identifier '{name}': expected 1..=63 lowercase ASCII/digit/underscore chars"
        ))
    );
    Ok(())
}

/// Build the replication-protocol command to create a temporary logical bootstrap slot exporting
/// a consistent snapshot (`R4-P1-02`).
pub fn bootstrap_slot_create_command(slot_name: &str) -> Result<String> {
    validate_simple_ident(slot_name, "bootstrap slot")?;
    Ok(format!(
        "CREATE_REPLICATION_SLOT {slot_name} TEMPORARY LOGICAL pgoutput EXPORT_SNAPSHOT"
    ))
}

/// Build the SQL session preamble to import an exported snapshot from the temporary bootstrap slot.
pub fn bootstrap_slot_import_snapshot_sql(
    snapshot_id: &str,
    lock_timeout_ms: u64,
) -> Result<String> {
    ensure!(
        !snapshot_id.is_empty()
            && snapshot_id.len() <= 64
            && snapshot_id
                .bytes()
                .all(|b| b.is_ascii_hexdigit() || b == b'-'),
        PgError::new(format!("invalid exported snapshot id '{snapshot_id}'"))
    );
    ensure!(
        lock_timeout_ms > 0,
        PgError::new("lock_timeout_ms must be positive")
    );
    Ok(format!(
        "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; \
         SET LOCAL lock_timeout = '{lock_timeout_ms}ms'; \
         SET TRANSACTION SNAPSHOT '{snapshot_id}'; \
         SET LOCAL row_security = off;"
    ))
}

/// Build the replication-protocol `START_REPLICATION` command for catch-up on a bootstrap slot.
pub fn bootstrap_slot_start_replication_command(
    slot_name: &str,
    start_lsn: u64,
    publication: &str,
) -> Result<String> {
    validate_simple_ident(slot_name, "bootstrap slot")?;
    validate_simple_ident(publication, "publication")?;
    Ok(format!(
        "START_REPLICATION SLOT {slot_name} LOGICAL {} (proto_version '2', publication_names '{publication}', binary 'true', streaming 'on', messages 'true')",
        lsn_text(start_lsn)
    ))
}

/// Build the SQL statement to drop a temporary bootstrap slot (MUST run only after handoff CAS).
pub fn bootstrap_slot_drop_sql(slot_name: &str) -> Result<String> {
    validate_simple_ident(slot_name, "bootstrap slot")?;
    Ok(format!("SELECT pg_drop_replication_slot('{slot_name}')"))
}
