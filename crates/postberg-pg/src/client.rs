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

//! TCP logical replication connection. SQL and COPY use a separate tokio-postgres session.
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use bytes::BufMut;
use bytes::BytesMut;
use exn::OptionExt;
use exn::ResultExt;
use exn::bail;
use exn::ensure;
use futures_util::TryStreamExt;
use futures_util::pin_mut;
use postgres_protocol::authentication::md5_hash;
use postgres_protocol::authentication::sasl::ChannelBinding;
use postgres_protocol::authentication::sasl::ScramSha256;
use serde::Deserialize;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::time::timeout;

use super::*;

/// Maximum decoded size allowed for a single row during initial binary COPY.
pub const MAX_BOOTSTRAP_ROW_BYTES: usize = 64 << 20;

const COPY_MAGIC: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";
const COPY_HEADER_MIN_BYTES: usize = 19;

enum CopyStep {
    NeedMore,
    ConsumedHeader(usize),
    Row(PgTuple, usize),
    Trailer(usize),
}

/// Stateful incremental decoder for PostgreSQL binary `COPY` streams.
///
/// Decodes rows directly from incoming wire frames without buffering the full
/// stream, carrying over at most one incomplete header or row across arbitrary
/// chunk boundaries while strictly enforcing `wire_limit` and `max_row_bytes`.
pub struct CopyBinaryStreamDecoder<'a> {
    rel: &'a Relation,
    wire_limit: usize,
    max_row_bytes: usize,
    pending: Vec<u8>,
    header_parsed: bool,
    done: bool,
}

impl<'a> CopyBinaryStreamDecoder<'a> {
    pub fn new(rel: &'a Relation, wire_limit: usize, max_row_bytes: usize) -> Self {
        Self {
            rel,
            wire_limit,
            max_row_bytes,
            pending: Vec::new(),
            header_parsed: false,
            done: false,
        }
    }

    pub fn is_done(&self) -> bool {
        self.done
    }

    fn try_decode_next(&self, buf: &[u8]) -> Result<CopyStep> {
        if !self.header_parsed {
            if buf.len() < COPY_HEADER_MIN_BYTES {
                return Ok(CopyStep::NeedMore);
            }
            ensure!(
                &buf[..11] == COPY_MAGIC,
                PgError::new("invalid COPY header")
            );
            let flags = u32::from_be_bytes([buf[11], buf[12], buf[13], buf[14]]);
            ensure!(flags >> 16 == 0, PgError::new("invalid COPY header"));
            let ext_len = u32::from_be_bytes([buf[15], buf[16], buf[17], buf[18]]) as usize;
            let total = COPY_HEADER_MIN_BYTES
                .checked_add(ext_len)
                .ok_or_raise(|| PgError::new("invalid COPY header"))?;
            ensure!(
                total <= self.max_row_bytes,
                PgError::new("COPY header exceeds max row size")
            );
            if buf.len() < total {
                return Ok(CopyStep::NeedMore);
            }
            return Ok(CopyStep::ConsumedHeader(total));
        }
        if buf.len() < 2 {
            return Ok(CopyStep::NeedMore);
        }
        ensure!(!self.done, PgError::new("COPY trailing data"));
        let n = u16::from_be_bytes([buf[0], buf[1]]);
        if n == u16::MAX {
            return Ok(CopyStep::Trailer(2));
        }
        ensure!(
            n as usize == self.rel.columns.len(),
            PgError::new("COPY schema mismatch")
        );
        let mut pos = 2usize;
        for _ in 0..n {
            if buf.len().saturating_sub(pos) < 4 {
                return Ok(CopyStep::NeedMore);
            }
            let size = u32::from_be_bytes([buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]]);
            pos += 4;
            if size != u32::MAX {
                let sz = size as usize;
                let end = pos
                    .checked_add(sz)
                    .ok_or_raise(|| PgError::new("COPY row exceeds 64 MiB decoded row limit"))?;
                ensure!(
                    end <= self.max_row_bytes,
                    PgError::new("COPY row exceeds 64 MiB decoded row limit")
                );
                if buf.len() < end {
                    return Ok(CopyStep::NeedMore);
                }
                pos = end;
            }
        }
        ensure!(
            pos <= self.max_row_bytes,
            PgError::new("COPY row exceeds 64 MiB decoded row limit")
        );
        let mut r = Reader(&buf[..pos]);
        let decoded =
            copy_row(self.rel, &mut r)?.ok_or_raise(|| PgError::new("unexpected COPY trailer"))?;
        Ok(CopyStep::Row(decoded, pos))
    }

    fn decode_slice(
        &mut self,
        mut slice: &[u8],
        on_row: &mut impl FnMut(PgTuple, usize) -> Result<bool>,
    ) -> Result<(usize, bool)> {
        let start_len = slice.len();
        while !slice.is_empty() {
            if self.done {
                bail!(PgError::new("COPY trailing data"));
            }
            match self.try_decode_next(slice)? {
                CopyStep::NeedMore => break,
                CopyStep::ConsumedHeader(used) => {
                    self.header_parsed = true;
                    slice = &slice[used..];
                }
                CopyStep::Trailer(used) => {
                    self.done = true;
                    slice = &slice[used..];
                }
                CopyStep::Row(row, used) => {
                    slice = &slice[used..];
                    if !on_row(row, used)? {
                        return Ok((start_len - slice.len(), false));
                    }
                }
            }
        }
        Ok((start_len - slice.len(), true))
    }

    /// Feed one wire `CopyData` frame and invoke `on_row(row, row_wire_bytes)` for
    /// each complete row. Returning `Ok(false)` from `on_row` stops decoding early.
    pub fn push_chunk(
        &mut self,
        chunk: &[u8],
        mut on_row: impl FnMut(PgTuple, usize) -> Result<bool>,
    ) -> Result<bool> {
        ensure!(
            chunk.len() + 4 <= self.wire_limit,
            PgError::new("COPY exceeds max_wire_frame_bytes")
        );
        if chunk.is_empty() {
            return Ok(true);
        }
        let mut rest = chunk;
        let mut step = 64 * 1024usize;
        while !self.pending.is_empty() && !rest.is_empty() {
            let take = rest.len().min(step);
            self.pending.extend_from_slice(&rest[..take]);
            rest = &rest[take..];
            let mut pending_buf = std::mem::take(&mut self.pending);
            let (used, keep_going) = self.decode_slice(&pending_buf, &mut on_row)?;
            if used == 0 {
                ensure!(
                    pending_buf.len() <= self.max_row_bytes,
                    PgError::new("COPY row exceeds 64 MiB decoded row limit")
                );
                self.pending = pending_buf;
                step = step.saturating_mul(2).min(self.max_row_bytes);
            } else if used < pending_buf.len() {
                pending_buf.drain(..used);
                ensure!(
                    pending_buf.len() <= self.max_row_bytes,
                    PgError::new("COPY row exceeds 64 MiB decoded row limit")
                );
                self.pending = pending_buf;
                step = 64 * 1024;
            }
            if !keep_going {
                return Ok(false);
            }
        }
        if !rest.is_empty() {
            let (used, keep_going) = self.decode_slice(rest, &mut on_row)?;
            if !keep_going {
                return Ok(false);
            }
            if used < rest.len() {
                let tail = &rest[used..];
                ensure!(
                    tail.len() <= self.max_row_bytes,
                    PgError::new("COPY row exceeds 64 MiB decoded row limit")
                );
                self.pending.extend_from_slice(tail);
            }
        }
        Ok(true)
    }

    /// Verify the stream reached the binary COPY trailer with no truncated bytes left over.
    pub fn finish(self) -> Result<()> {
        ensure!(
            self.done && self.pending.is_empty(),
            PgError::new("truncated COPY")
        );
        Ok(())
    }
}

/// Incrementally decode PostgreSQL binary `COPY` chunks from an iterator of
/// wire frames into bounded row batches, enforcing the per-row decoded size
/// limit and wire frame limit on every chunk.
pub fn decode_copy_binary_chunks<'a>(
    rel: &Relation,
    wire_limit: usize,
    chunk_max_bytes: usize,
    chunk_max_rows: usize,
    chunks: impl IntoIterator<Item = &'a [u8]>,
    mut on_chunk: impl FnMut(Vec<PgTuple>, bool) -> Result<()>,
) -> Result<()> {
    let overhead = rel.columns.len() * std::mem::size_of::<PgValue>() + 64;
    let mut rows = Vec::new();
    let mut chunk_bytes = 0usize;
    let mut decoder = CopyBinaryStreamDecoder::new(rel, wire_limit, MAX_BOOTSTRAP_ROW_BYTES);
    for chunk in chunks {
        decoder.push_chunk(chunk, |decoded, row_wire| {
            let rb = row_wire.saturating_add(overhead);
            if !rows.is_empty()
                && (chunk_bytes.saturating_add(rb) > chunk_max_bytes
                    || rows.len() >= chunk_max_rows)
            {
                on_chunk(std::mem::take(&mut rows), false)?;
                chunk_bytes = 0;
            }
            chunk_bytes = chunk_bytes.saturating_add(rb);
            rows.push(decoded);
            if chunk_bytes >= chunk_max_bytes || rows.len() >= chunk_max_rows {
                on_chunk(std::mem::take(&mut rows), false)?;
                chunk_bytes = 0;
            }
            Ok(true)
        })?;
    }
    decoder.finish()?;
    on_chunk(rows, true)?;
    Ok(())
}

#[derive(Deserialize, Clone)]
pub struct Source {
    pub sslmode: Option<SslMode>,
    pub sslrootcert: Option<std::path::PathBuf>,
    pub host: String,
    pub port: u16,
    pub user: String,
    pub database: String,
    pub slot: String,
    pub publication: String,
    pub namespace: String,
    pub table: Option<String>,
    pub tables: Option<Vec<String>>,
}

fn identifier(id: &str) -> Result<()> {
    ensure!(
        !id.is_empty()
            && id.len() <= 63
            && id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'),
        PgError::new("expected simple lowercase identifier")
    );
    Ok(())
}

impl Source {
    /// Open a TLS-aware SQL connection to the configured PostgreSQL source.
    pub async fn connect_sql(&self, password: &str) -> Result<tokio_postgres::Client> {
        let (client, connection) = tokio_postgres::Config::new()
            .host(&self.host)
            .port(self.port)
            .dbname(&self.database)
            .user(&self.user)
            .password(password)
            .application_name("postberg")
            .ssl_mode(self.sslmode.unwrap_or_default().into())
            .connect(tokio_postgres_rustls::MakeRustlsConnect::new(
                self.tls_config()?,
            ))
            .await
            .map_err(|e| {
                raise_tokio_postgres(
                    e,
                    format!(
                        "failed to connect SQL client to {}:{}/{}",
                        self.host, self.port, self.database
                    ),
                )
            })?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        Ok(client)
    }

    /// Return a cloned [`Source`] retaining only the specified active table names.
    pub fn retain_tables(&self, active: &[String]) -> Self {
        let mut next = self.clone();
        if next.tables.is_some() {
            next.tables = Some(active.to_vec());
        } else if active.len() == 1 {
            next.table = Some(active[0].clone());
        } else {
            next.table = None;
            next.tables = Some(active.to_vec());
        }
        next
    }

    /// Return a cloned [`Source`] with the given retired table names removed.
    pub fn without_tables(&self, retired: &[String]) -> Self {
        let mut next = self.clone();
        if let Some(tables) = &mut next.tables {
            tables.retain(|name| !retired.iter().any(|r| r == name));
        }
        next
    }

    /// Return the configured tables in snapshot order. Each needs a distinct destination.
    pub fn table_names(&self) -> Result<Vec<String>> {
        let names = match (&self.table, &self.tables) {
            (Some(name), None) => std::slice::from_ref(name),
            (None, Some(names)) if !names.is_empty() => names.as_slice(),
            _ => bail!(PgError::new(
                "set exactly one of source.table or non-empty source.tables"
            )),
        };
        let mut seen = HashSet::new();
        for name in names {
            identifier(name)?;
            ensure!(
                seen.insert(name),
                PgError::new(format!("duplicate source table {name}"))
            );
        }
        Ok(names.to_vec())
    }
}

pub const DEFAULT_MAX_WIRE_FRAME_BYTES: u32 = 64 << 20;
// The same reader handles authentication, IDENTIFY_SYSTEM and the result of
// CREATE_REPLICATION_SLOT, which arrives after the slot is already persistent.
pub const MIN_WIRE_FRAME_BYTES: u32 = 64 << 10;
pub fn validate_wire_limit(bytes: u32) -> Result<()> {
    ensure!(
        (MIN_WIRE_FRAME_BYTES..=1 << 30).contains(&bytes),
        PgError::new("invalid max_wire_frame_bytes (expected 65536..=1073741824)")
    );
    Ok(())
}

pub struct PayloadReader {
    input: Box<dyn tokio::io::AsyncRead + Unpin + Send>,
    limit: u32,
    progress: Arc<AtomicU64>,
    streamed: bool,
}
pub struct Feedback(Box<dyn tokio::io::AsyncWrite + Unpin + Send>);

pub struct Lineage {
    pub system_id: String,
    pub timeline: u32,
    pub database_oid: u32,
    pub tables: std::collections::BTreeMap<String, u32>,
    pub attributes: std::collections::BTreeMap<String, String>,
    pub partition_leaves: std::collections::BTreeMap<u32, Vec<u32>>,
    pub slot: Option<SlotObservation>,
}

/// Build an actionable diagnostic error when a configured PostgreSQL table lacks a primary key.
pub fn missing_pk_error(
    namespace: &str,
    name: &str,
    replident: &str,
    candidate_unique_index: Option<&str>,
) -> PgError {
    let q_ns = quote_ident(namespace);
    let q_name = quote_ident(name);
    let fix = match candidate_unique_index {
        Some(idx) => {
            let q_idx = quote_ident(idx);
            format!(
                "promote existing UNIQUE NOT NULL index with: ALTER TABLE {q_ns}.{q_name} ADD PRIMARY KEY USING INDEX {q_idx};"
            )
        }
        None => format!(
            "add a primary key, e.g. ALTER TABLE {q_ns}.{q_name} ADD COLUMN _postberg_id bigserial PRIMARY KEY;"
        ),
    };
    let msg = match replident {
        "f" => format!(
            "table {q_ns}.{q_name} has no primary key (REPLICA IDENTITY FULL without a primary key is not supported because Postberg indexes rows by primary key to avoid Iceberg equality deletes). Fix: {fix}"
        ),
        "n" => format!(
            "table {q_ns}.{q_name} has no primary key and REPLICA IDENTITY NOTHING. Fix: {fix} Then set REPLICA IDENTITY DEFAULT or FULL."
        ),
        "i" => format!(
            "table {q_ns}.{q_name} has no primary key (REPLICA IDENTITY USING INDEX requires a PRIMARY KEY constraint). Fix: {fix}"
        ),
        _ => format!(
            "table {q_ns}.{q_name} has no primary key (valid immediate non-deferrable primary key required). Fix: {fix}"
        ),
    };
    PgError::new(msg)
}

/// Build an actionable diagnostic error when a partitioned table is replicated through a
/// publication with `publish_via_partition_root = false`.
pub fn partitioned_via_root_error(namespace: &str, name: &str, publication: &str) -> PgError {
    let q_ns = quote_ident(namespace);
    let q_name = quote_ident(name);
    let q_pub = quote_ident(publication);
    PgError::new(format!(
        "partitioned table {q_ns}.{q_name} requires publication {q_pub} to enable publish_via_partition_root = true. Fix: ALTER PUBLICATION {q_pub} SET (publish_via_partition_root = true);"
    ))
}

#[derive(Clone, Debug)]
pub struct SlotObservation {
    pub confirmed: u64,
    pub restart: Option<u64>,
    pub wal_status: Option<String>,
    pub invalidation_reason: Option<String>,
    pub safe_wal_size: Option<i64>,
}
impl SlotObservation {
    pub fn validate(&self) -> Result<u64> {
        // NULL safe_wal_size is normal with unlimited slot retention.
        // Unreserved WAL can already be queued for removal.
        ensure!(
            matches!(self.wal_status.as_deref(), Some("reserved" | "extended"))
                && self.invalidation_reason.is_none()
                && self.restart.is_some_and(|lsn| lsn <= self.confirmed)
                && self.safe_wal_size.is_none_or(|bytes| bytes > 0),
            PgError::new(format!(
                "replication slot invalid or required WAL unavailable: {self:?}"
            ))
        );
        Ok(self.confirmed)
    }
}
/// Live PostgreSQL catalog metadata for one table column, used to prove
/// `pg_attnum` identity and non-volatile `initial-default` values during
/// online schema evolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogColumnInfo {
    pub attnum: i16,
    pub name: String,
    pub oid: u32,
    pub typmod: i32,
    pub key: bool,
    pub not_null: bool,
    pub has_default: bool,
    pub has_missing: bool,
    pub missing_val_text: Option<String>,
    pub xmin: u32,
}

/// Reconciles leaf-partition `(attname, atthasmissing, missing_val_text)` observations onto a
/// partitioned root's [`CatalogColumnInfo`] list.
///
/// PostgreSQL records `atthasmissing` / `attmissingval` on leaf partitions rather than the
/// partitioned parent (`relkind = 'p'`). When all leaves agree on a missing value, it is lifted
/// onto the parent column so `ADD COLUMN ... DEFAULT` followed by `DROP DEFAULT` still preserves
/// the exact historical default. When leaves disagree (e.g. mixed attached partitions), the column
/// is marked `has_default = true, has_missing = false` so newly added columns fail closed and
/// require a resnapshot instead of silently backfilling `NULL`.
pub fn apply_partition_leaf_missing_values(
    columns: &mut [CatalogColumnInfo],
    leaf_entries: &[(String, bool, Option<String>)],
) {
    let mut by_col: std::collections::BTreeMap<&str, Vec<(bool, Option<&str>)>> =
        std::collections::BTreeMap::new();
    for (name, has_missing, missing_val) in leaf_entries {
        by_col
            .entry(name.as_str())
            .or_default()
            .push((*has_missing, missing_val.as_deref()));
    }
    for col in columns {
        let Some(states) = by_col.get(col.name.as_str()) else {
            continue;
        };
        let Some(&first) = states.first() else {
            continue;
        };
        let all_agree = states.iter().all(|s| *s == first);
        if all_agree {
            if first.0 {
                col.has_missing = true;
                col.missing_val_text = first.1.map(str::to_owned);
            }
        } else {
            col.has_default = true;
            col.has_missing = false;
            col.missing_val_text = None;
        }
    }
}

/// Live PostgreSQL catalog metadata for one replicated relation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogRelationInfo {
    pub relid: u32,
    pub relfilenode: u32,
    pub identity: u8,
    pub columns: Vec<CatalogColumnInfo>,
    pub pk_attnums: Vec<i16>,
}

impl CatalogRelationInfo {
    /// Return indices into [`Self::columns`] for primary-key columns in authoritative
    /// PostgreSQL primary-key index order (`pk_attnums` when populated, else `key == true` order).
    pub fn pk_column_indices(&self) -> Result<Vec<usize>> {
        if self.pk_attnums.is_empty() {
            let indices: Vec<usize> = self
                .columns
                .iter()
                .enumerate()
                .filter_map(|(i, c)| c.key.then_some(i))
                .collect();
            ensure!(!indices.is_empty(), PgError::new("primary key required"));
            return Ok(indices);
        }
        let mut seen = std::collections::BTreeSet::new();
        let mut indices = Vec::with_capacity(self.pk_attnums.len());
        for &att in &self.pk_attnums {
            ensure!(
                att > 0 && seen.insert(att),
                PgError::new(format!("invalid or duplicate catalog PK attnum {att}"))
            );
            let idx = self
                .columns
                .iter()
                .position(|c| c.attnum == att && c.key)
                .ok_or_raise(|| {
                    PgError::new(format!("catalog PK attnum {att} missing or not marked key"))
                })?;
            indices.push(idx);
        }
        let key_count = self.columns.iter().filter(|c| c.key).count();
        ensure!(
            indices.len() == key_count,
            PgError::new("catalog pk_attnums disagrees with key columns")
        );
        Ok(indices)
    }
}

type Attributes = std::collections::BTreeMap<String, String>;
pub struct Certification {
    pub(crate) client: tokio_postgres::Client,
    pub(crate) source: Source,
    contract: std::sync::Mutex<(Source, Attributes)>,
}
impl Certification {
    pub fn sql_client(&self) -> &tokio_postgres::Client {
        &self.client
    }
    pub fn source(&self) -> &Source {
        &self.source
    }
    /// Remove retired tables from this certification handle so subsequent contract
    /// verification checks only active replicated tables.
    pub fn retire_tables(&self, retired: &[String]) {
        if retired.is_empty() {
            return;
        }
        let mut guard = self.contract.lock().unwrap();
        guard.0 = guard.0.without_tables(retired);
        for name in retired {
            guard.1.remove(name);
        }
    }
    pub async fn verify(&self) -> Result<()> {
        let (source, attributes) = {
            let guard = self.contract.lock().unwrap();
            (guard.0.clone(), guard.1.clone())
        };
        verify_contract_mode(&self.client, &source, Some(&attributes), true).await
    }
    /// Fetch authoritative `pg_attribute` (`attnum`, type, PK membership,
    /// `atthasmissing` / `attmissingval`) and `pg_relation_filenode` metadata
    /// for one table in this certification's namespace.
    pub async fn fetch_relation_catalog(&self, table_name: &str) -> Result<CatalogRelationInfo> {
        let rows = self
            .client
            .query(
                "SELECT c.oid,
                        COALESCE(pg_relation_filenode(c.oid), 0),
                        c.relreplident::text,
                        a.attnum,
                        a.attname,
                        a.atttypid,
                        a.atttypmod,
                        EXISTS(
                            SELECT 1
                            FROM pg_index i
                            WHERE i.indrelid = c.oid
                              AND i.indisprimary
                              AND a.attnum = ANY(i.indkey[0:i.indnkeyatts-1])
                        ),
                        a.attnotnull,
                        a.atthasdef,
                        a.atthasmissing,
                        CASE
                            WHEN a.atthasmissing AND a.attmissingval IS NOT NULL
                            THEN CASE
                                WHEN a.atttypid IN (114, 3802)
                                    THEN (to_jsonb(a.attmissingval)->0)::text
                                ELSE to_jsonb(a.attmissingval)->>0
                            END
                            ELSE NULL
                        END,
                        a.xmin::text::bigint,
                        c.relkind::text,
                        COALESCE(
                            (
                                SELECT i.indkey[0:i.indnkeyatts-1]::int2[]
                                FROM pg_index i
                                WHERE i.indrelid = c.oid AND i.indisprimary
                                LIMIT 1
                            ),
                            ARRAY[]::int2[]
                        )
                 FROM pg_class c
                 JOIN pg_namespace n ON n.oid = c.relnamespace
                 JOIN pg_attribute a ON a.attrelid = c.oid
                 WHERE n.nspname = $1
                   AND c.relname = $2
                   AND a.attnum > 0
                   AND NOT a.attisdropped
                   AND a.attgenerated = ''
                 ORDER BY a.attnum",
                &[&self.source.namespace, &table_name],
            )
            .await
            .map_err(|e| {
                raise_tokio_postgres(
                    e,
                    format!(
                        "failed to query catalog columns for \"{}\".\"{table_name}\"",
                        self.source.namespace
                    ),
                )
            })?;
        let first = rows.first().ok_or_raise(|| {
            PgError::new(format!(
                "source table \"{}\".\"{table_name}\" missing or has no visible columns",
                self.source.namespace
            ))
        })?;
        let relid: u32 = first.get(0);
        let relfilenode: u32 = first.get(1);
        let ident_str: String = first.get(2);
        let relkind: String = first.get(13);
        let pk_attnums: Vec<i16> = first.get(14);
        let identity = ident_str
            .as_bytes()
            .first()
            .copied()
            .ok_or_raise(|| PgError::new("empty relreplident"))?;
        let mut columns = Vec::with_capacity(rows.len());
        for row in rows {
            let xmin_raw: i64 = row.get(12);
            let xmin = u32::try_from(xmin_raw)
                .or_raise(|| PgError::new(format!("invalid pg_attribute.xmin {xmin_raw}")))?;
            columns.push(CatalogColumnInfo {
                attnum: row.get(3),
                name: row.get(4),
                oid: row.get(5),
                typmod: row.get(6),
                key: row.get(7),
                not_null: row.get(8),
                has_default: row.get(9),
                has_missing: row.get(10),
                missing_val_text: row.get(11),
                xmin,
            });
        }
        if relkind == "p" {
            let leaf_rows = self
                .client
                .query(
                    "WITH RECURSIVE tree AS (
                         SELECT c.oid, c.relkind
                         FROM pg_inherits ih
                         JOIN pg_class c ON c.oid = ih.inhrelid
                         WHERE ih.inhparent = $1
                         UNION ALL
                         SELECT c.oid, c.relkind
                         FROM pg_inherits ih
                         JOIN tree t ON t.oid = ih.inhparent
                         JOIN pg_class c ON c.oid = ih.inhrelid
                     )
                     SELECT a.attname,
                            a.atthasmissing,
                            CASE
                                WHEN a.atthasmissing AND a.attmissingval IS NOT NULL
                                THEN CASE
                                    WHEN a.atttypid IN (114, 3802)
                                        THEN (to_jsonb(a.attmissingval)->0)::text
                                    ELSE to_jsonb(a.attmissingval)->>0
                                END
                                ELSE NULL
                            END
                     FROM tree l
                     JOIN pg_attribute a ON a.attrelid = l.oid
                     WHERE l.relkind <> 'p'
                       AND a.attnum > 0
                       AND NOT a.attisdropped
                       AND a.attgenerated = ''",
                    &[&relid],
                )
                .await
                .map_err(|e| {
                    raise_tokio_postgres(
                        e,
                        format!(
                            "failed to query leaf partition defaults for \"{}\".\"{table_name}\"",
                            self.source.namespace
                        ),
                    )
                })?;
            let entries: Vec<(String, bool, Option<String>)> = leaf_rows
                .into_iter()
                .map(|r| (r.get(0), r.get(1), r.get(2)))
                .collect();
            apply_partition_leaf_missing_values(&mut columns, &entries);
        }
        Ok(CatalogRelationInfo {
            relid,
            relfilenode,
            identity,
            columns,
            pk_attnums,
        })
    }
    /// Fetch live child partition leaf OIDs for the given partitioned root OIDs.
    pub async fn fetch_partition_leaves(
        &self,
        root_oids: &[u32],
    ) -> Result<std::collections::BTreeMap<u32, Vec<u32>>> {
        let mut leaves = std::collections::BTreeMap::<u32, Vec<u32>>::new();
        if root_oids.is_empty() {
            return Ok(leaves);
        }
        let rows = self
            .client
            .query(
                "SELECT ih.inhparent, ih.inhrelid
                 FROM pg_inherits ih
                 JOIN pg_class p ON p.oid = ih.inhparent
                 JOIN pg_class ch ON ch.oid = ih.inhrelid
                 WHERE ih.inhparent = ANY($1::oid[])
                   AND p.relkind = 'p'
                   AND ch.relispartition
                 ORDER BY ih.inhparent, ih.inhrelid",
                &[&root_oids],
            )
            .await
            .map_err(|e| raise_tokio_postgres(e, "failed to refresh partition leaf OIDs"))?;
        for row in rows {
            let parent: u32 = row.get(0);
            let child: u32 = row.get(1);
            leaves.entry(parent).or_default().push(child);
        }
        Ok(leaves)
    }

    pub async fn marker(&self) -> Result<(u64, Vec<u8>)> {
        let token = uuid::Uuid::new_v4().to_string();
        let row = self
            .client
            .query_one(
                "SELECT pg_logical_emit_message(false,'postberg.idle',$1::text)::text",
                &[&token],
            )
            .await
            .map_err(|e| raise_tokio_postgres(e, "failed to emit postberg.idle logical message"))?;
        Ok((parse_lsn(row.get(0))?, token.into_bytes()))
    }
}

/// Compare two serialized contract evidence payloads (`SlotIncarnation.attributes`).
///
/// Exact equality always succeeds. Otherwise, both payloads must be valid contract
/// JSON arrays with identical publication, table OID, replica identity, and primary
/// key constraint/index identities, and the column list (`cols.attrs`) may differ
/// only by safe online schema evolution (non-PK `ADD`/`DROP`/`RENAME COLUMN` and
/// lossless type widening). Any publication tampering, PK change, narrowing, or
/// incompatible type rewrite fails closed.
pub fn contract_evidence_compatible(saved: &str, live: &str) -> Result<()> {
    if saved == live {
        return Ok(());
    }
    let parse_arr = |raw: &str| -> Result<Vec<serde_json::Value>> {
        let val: serde_json::Value = serde_json::from_str(raw).or_raise(|| {
            PgError::new("source contract or publication identity changed, resnapshot required")
        })?;
        val.as_array()
            .filter(|arr| arr.len() >= 15)
            .cloned()
            .ok_or_raise(|| {
                PgError::new("source contract or publication identity changed, resnapshot required")
            })
    };
    let old = parse_arr(saved)?;
    let new = parse_arr(live)?;
    // Indices 0..=7: p.oid, p.xmin, p.ctid, pr.oid, pr.xmin, pr.ctid, c.oid, c.relreplident.
    ensure!(
        old[..8] == new[..8],
        PgError::new("publication or table identity changed, resnapshot required")
    );
    // Indices 9..=14: pk.oid, i.indexrelid, i.indkey, i.indclass, i.indcollation, i.indoption.
    ensure!(
        old[9..15] == new[9..15],
        PgError::new("primary key constraint or index identity changed, resnapshot required")
    );
    let pk_attnums: std::collections::BTreeSet<i16> = match &old[11] {
        serde_json::Value::Array(arr) => arr
            .iter()
            .map(|v| {
                v.as_i64()
                    .and_then(|n| i16::try_from(n).ok())
                    .ok_or_raise(|| PgError::new("invalid primary key attnum"))
            })
            .collect::<Result<_>>()?,
        serde_json::Value::String(s) => s
            .split_whitespace()
            .map(|tok| {
                tok.parse::<i16>()
                    .or_raise(|| PgError::new("invalid primary key attnum string"))
            })
            .collect::<Result<_>>()?,
        _ => bail!(PgError::new("invalid primary key index attributes")),
    };
    let parse_u32 = |v: &serde_json::Value, label: &str| -> Result<u32> {
        v.as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .or_else(|| v.as_str().and_then(|s| s.parse::<u32>().ok()))
            .ok_or_raise(|| PgError::new(format!("invalid {label}")))
    };
    let parse_i16 = |v: &serde_json::Value, label: &str| -> Result<i16> {
        v.as_i64()
            .and_then(|n| i16::try_from(n).ok())
            .or_else(|| v.as_str().and_then(|s| s.parse::<i16>().ok()))
            .ok_or_raise(|| PgError::new(format!("invalid {label}")))
    };
    let parse_i32 = |v: &serde_json::Value, label: &str| -> Result<i32> {
        v.as_i64()
            .and_then(|n| i32::try_from(n).ok())
            .or_else(|| v.as_str().and_then(|s| s.parse::<i32>().ok()))
            .ok_or_raise(|| PgError::new(format!("invalid {label}")))
    };
    let parse_attrs = |val: &serde_json::Value| -> Result<Vec<(i16, String, u32, i32)>> {
        val.as_array()
            .ok_or_raise(|| PgError::new("invalid contract attributes array"))?
            .iter()
            .map(|entry| {
                let arr = entry
                    .as_array()
                    .filter(|a| a.len() == 4)
                    .ok_or_raise(|| PgError::new("invalid contract attribute tuple"))?;
                let attnum = parse_i16(&arr[0], "attnum")?;
                let name = arr[1]
                    .as_str()
                    .ok_or_raise(|| PgError::new("invalid attname"))?
                    .to_owned();
                let oid = parse_u32(&arr[2], "atttypid")?;
                let typmod = parse_i32(&arr[3], "atttypmod")?;
                Ok((attnum, name, oid, typmod))
            })
            .collect()
    };
    let old_attrs = parse_attrs(&old[8])?;
    let new_attrs = parse_attrs(&new[8])?;
    let old_by_attnum: std::collections::BTreeMap<i16, &(i16, String, u32, i32)> =
        old_attrs.iter().map(|a| (a.0, a)).collect();
    let new_by_attnum: std::collections::BTreeMap<i16, &(i16, String, u32, i32)> =
        new_attrs.iter().map(|a| (a.0, a)).collect();
    let max_old_attnum = old_attrs.iter().map(|a| a.0).max().unwrap_or(0);

    for &pk_att in &pk_attnums {
        let Some(old_col) = old_by_attnum.get(&pk_att) else {
            bail!(PgError::new(
                "primary key column missing from saved contract, resnapshot required"
            ));
        };
        let Some(new_col) = new_by_attnum.get(&pk_att) else {
            bail!(PgError::new(
                "primary key column dropped or altered, resnapshot required"
            ));
        };
        ensure!(
            old_col.2 == new_col.2 && old_col.3 == new_col.3,
            PgError::new(format!(
                "primary key column '{}' type changed, resnapshot required",
                new_col.1
            ))
        );
    }
    for (attnum, name, new_oid, new_typmod) in &new_attrs {
        if let Some(old_col) = old_by_attnum.get(attnum) {
            ensure!(
                crate::safe_type_evolution(old_col.2, old_col.3, *new_oid, *new_typmod)?,
                PgError::new(format!(
                    "incompatible column type change on '{name}' (OID {} -> {}), resnapshot required",
                    old_col.2, new_oid
                ))
            );
        } else {
            ensure!(
                *attnum > max_old_attnum && !pk_attnums.contains(attnum),
                PgError::new(format!(
                    "unsafe column attribute change on '{name}', resnapshot required"
                ))
            );
        }
    }
    Ok(())
}

/// Compare two PostgreSQL 32-bit transaction IDs (`pg_attribute.xmin` vs
/// `pgoutput` transaction `xid`) using PostgreSQL's modulo-2^32 ordering.
/// `BootstrapTransactionId` (`1`) and `FrozenTransactionId` (`2`) always
/// precede every normal transaction ID (`>= 3`).
pub fn xid_precedes_or_eq(xmin: u32, tx_xid: u32) -> bool {
    if xmin <= 2 {
        return true;
    }
    if tx_xid <= 2 {
        return false;
    }
    (xmin.wrapping_sub(tx_xid) as i32) <= 0
}

/// Resolve an incoming `pgoutput` wire [`Relation`] against authoritative live
/// PostgreSQL catalog metadata (`pg_attribute`, `attmissingval`, `xmin`,
/// `relfilenode`), proving `pg_attnum` identity and non-volatile
/// `initial_default` values.
///
/// Fails closed if a newer DDL ahead of the replication stream dropped, renamed,
/// retyped, or dropped-and-readded any column referenced by `wire`.
pub fn resolve_wire_relation(
    wire: &Relation,
    current: &Relation,
    catalog: &CatalogRelationInfo,
    tx_xid: Option<u32>,
) -> Result<Relation> {
    ensure!(
        catalog.relid == wire.id,
        PgError::new("source table OID mismatch during catalog resolution, resnapshot required")
    );
    ensure!(
        matches!(wire.identity, b'd' | b'f'),
        PgError::new("unsupported replica identity, resnapshot required")
    );
    let current_uses_attnum =
        !current.columns.is_empty() && current.columns.iter().all(|c| c.attnum > 0);
    let relfilenode_changed = current
        .relfilenode
        .is_some_and(|prev| prev != catalog.relfilenode);

    let mut columns = Vec::with_capacity(wire.columns.len());
    let mut matched_attnums = std::collections::BTreeSet::new();
    let mut last_attnum: i16 = 0;
    for wire_col in &wire.columns {
        let cat_col = catalog
            .columns
            .iter()
            .find(|c| c.name == wire_col.name)
            .ok_or_raise(|| {
                PgError::new(format!(
                    "column '{}' from replication stream no longer matches live catalog (concurrent drop/rename ahead of stream), resnapshot required",
                    wire_col.name
                ))
            })?;
        ensure!(
            cat_col.attnum > last_attnum,
            PgError::new(format!(
                "non-monotonic pg_attnum ordering for column '{}', resnapshot required",
                wire_col.name
            ))
        );
        last_attnum = cat_col.attnum;
        ensure!(
            wire_col.oid == cat_col.oid && wire_col.typmod == cat_col.typmod,
            PgError::new(format!(
                "column '{}' type changed ahead of replication stream (stream OID {}/{} vs catalog OID {}/{}); manual resnapshot required",
                wire_col.name, wire_col.oid, wire_col.typmod, cat_col.oid, cat_col.typmod
            ))
        );
        let existing_col = if current_uses_attnum {
            current.columns.iter().find(|o| o.attnum == cat_col.attnum)
        } else {
            current.columns.iter().find(|o| o.name == wire_col.name)
        };
        let unchanged_existing = current_uses_attnum
            && existing_col.is_some_and(|o| {
                o.name == wire_col.name && o.oid == wire_col.oid && o.typmod == wire_col.typmod
            });
        if let Some(xid) = tx_xid
            && !unchanged_existing
        {
            ensure!(
                xid_precedes_or_eq(cat_col.xmin, xid),
                PgError::new(format!(
                    "column '{}' was modified by a newer DDL transaction (xmin {} > stream xid {}) ahead of the replication stream; manual resnapshot required",
                    wire_col.name, cat_col.xmin, xid
                ))
            );
        }
        matched_attnums.insert(cat_col.attnum);
        let is_existing = existing_col.is_some();
        let initial_default = if is_existing {
            None
        } else if cat_col.has_missing {
            match &cat_col.missing_val_text {
                Some(text) => {
                    let parsed = wire_col.value(&Datum::Text(text.clone())).or_raise(|| {
                        PgError::new(format!(
                            "failed to decode initial default for added column '{}', resnapshot required",
                            wire_col.name
                        ))
                    })?;
                    if parsed == PgValue::Null {
                        None
                    } else {
                        Some(crate::ColumnDefault(parsed))
                    }
                }
                None => None,
            }
        } else {
            if relfilenode_changed
                || (cat_col.has_default && (cat_col.not_null || catalog.relfilenode == 0))
            {
                bail!(PgError::new(format!(
                    "column '{}' was added with a volatile or table-rewriting default (or inconsistent partition leaves) that cannot be proven via pg_attribute.atthasmissing; manual resnapshot required",
                    wire_col.name
                )));
            }
            None
        };
        columns.push(Column {
            name: wire_col.name.clone(),
            oid: wire_col.oid,
            typmod: wire_col.typmod,
            key: cat_col.key,
            id: 0,
            attnum: cat_col.attnum,
            initial_default,
        });
    }
    if let Some(xid) = tx_xid {
        for extra in catalog
            .columns
            .iter()
            .filter(|c| !matched_attnums.contains(&c.attnum))
        {
            ensure!(
                !xid_precedes_or_eq(extra.xmin, xid),
                PgError::new(format!(
                    "catalog column '{}' (xmin {}) is missing from replication stream (xid {}); manual resnapshot required",
                    extra.name, extra.xmin, xid
                ))
            );
        }
    }
    Ok(Relation {
        id: wire.id,
        namespace: wire.namespace.clone(),
        name: wire.name.clone(),
        identity: wire.identity,
        columns,
        attnum_field_ids: current.attnum_field_ids.clone(),
        relfilenode: Some(catalog.relfilenode),
        pk_attnums: catalog.pk_attnums.clone(),
    })
}

/// Validate live PostgreSQL catalog state against the last checkpointed
/// [`Relation`] on startup or reconnect. Catches offline destructive DDL
/// (such as narrowing a previously widened column `int2 -> int8 -> int4` or
/// adding a volatile-default column) before replication resumes.
pub fn validate_live_catalog_against_relation(
    current: &Relation,
    catalog: &CatalogRelationInfo,
) -> Result<()> {
    ensure!(
        catalog.relid == current.id && matches!(catalog.identity, b'd' | b'f'),
        PgError::new("source table identity or replica identity changed, resnapshot required")
    );
    let current_uses_attnum =
        !current.columns.is_empty() && current.columns.iter().all(|c| c.attnum > 0);
    let old_pk_idx = current.pk_column_indices()?;
    let new_pk_idx = catalog.pk_column_indices()?;
    if current_uses_attnum {
        let old_pks: Vec<(i16, u32, i32)> = old_pk_idx
            .iter()
            .map(|&i| {
                let c = &current.columns[i];
                (c.attnum, c.oid, c.typmod)
            })
            .collect();
        let new_pks: Vec<(i16, u32, i32)> = new_pk_idx
            .iter()
            .map(|&i| {
                let c = &catalog.columns[i];
                (c.attnum, c.oid, c.typmod)
            })
            .collect();
        ensure!(
            old_pks == new_pks,
            PgError::new("primary key change requires resnapshot")
        );
        let relfilenode_changed = current
            .relfilenode
            .is_some_and(|prev| prev != catalog.relfilenode);
        for cat_col in &catalog.columns {
            if let Some(old_col) = current.columns.iter().find(|c| c.attnum == cat_col.attnum) {
                ensure!(
                    crate::safe_type_evolution(
                        old_col.oid,
                        old_col.typmod,
                        cat_col.oid,
                        cat_col.typmod
                    )?,
                    PgError::new(format!(
                        "incompatible type change for column '{}' (OID {} -> {}), resnapshot required",
                        cat_col.name, old_col.oid, cat_col.oid
                    ))
                );
            } else {
                ensure!(
                    !current.attnum_field_ids.contains_key(&cat_col.attnum),
                    PgError::new(format!(
                        "reused dropped pg_attnum {} for column '{}', resnapshot required",
                        cat_col.attnum, cat_col.name
                    ))
                );
                if !cat_col.has_missing
                    && (relfilenode_changed
                        || (cat_col.has_default && (cat_col.not_null || catalog.relfilenode == 0)))
                {
                    bail!(PgError::new(format!(
                        "column '{}' was added with a volatile or table-rewriting default (or inconsistent partition leaves) that cannot be proven via pg_attribute.atthasmissing; manual resnapshot required",
                        cat_col.name
                    )));
                }
            }
        }
    } else {
        let old_pks: Vec<(&str, u32, i32)> = old_pk_idx
            .iter()
            .map(|&i| {
                let c = &current.columns[i];
                (c.name.as_str(), c.oid, c.typmod)
            })
            .collect();
        let new_pks: Vec<(&str, u32, i32)> = new_pk_idx
            .iter()
            .map(|&i| {
                let c = &catalog.columns[i];
                (c.name.as_str(), c.oid, c.typmod)
            })
            .collect();
        ensure!(
            old_pks == new_pks,
            PgError::new("primary key change requires resnapshot")
        );
        for cat_col in &catalog.columns {
            if let Some(old_col) = current.columns.iter().find(|c| c.name == cat_col.name) {
                ensure!(
                    crate::safe_type_evolution(
                        old_col.oid,
                        old_col.typmod,
                        cat_col.oid,
                        cat_col.typmod
                    )?,
                    PgError::new(format!(
                        "incompatible type change for column '{}' (OID {} -> {}), resnapshot required",
                        cat_col.name, old_col.oid, cat_col.oid
                    ))
                );
            }
        }
    }
    Ok(())
}

// Reserve the SQL driver's row buffers, table selection and parameter
// encoding once for the lifetime of the writer. One row describes one
// PostgreSQL relation (at most 1600 columns, 63-byte identifiers).
pub fn contract_buffer_bytes(tables: usize) -> usize {
    (8 << 20) + 1024 * tables
}

pub fn contract_entry_bytes(name: &str, evidence: &str) -> usize {
    512 + 2 * name.len() + evidence.len()
}

async fn verify_contract(
    client: &tokio_postgres::Client,
    s: &Source,
    expected: Option<&Attributes>,
) -> Result<()> {
    verify_contract_mode(client, s, expected, false).await
}

async fn verify_contract_mode(
    client: &tokio_postgres::Client,
    s: &Source,
    expected: Option<&Attributes>,
    allow_evolution: bool,
) -> Result<()> {
    let mut prior = expected.map(|attrs| attrs.iter());
    contract(client, s, |name, _, evidence| {
        if let Some(rows) = &mut prior {
            let Some((k, v)) = rows.next() else {
                bail!(PgError::new(
                    "Mode B attribute or publication identity changed, resnapshot required"
                ));
            };
            ensure!(
                k == name,
                PgError::new(
                    "Mode B attribute or publication identity changed, resnapshot required"
                )
            );
            if allow_evolution {
                contract_evidence_compatible(v, evidence)?;
            } else {
                ensure!(
                    v == evidence,
                    PgError::new(
                        "Mode B attribute or publication identity changed, resnapshot required"
                    )
                );
            }
        }
        Ok(())
    })
    .await?;
    ensure!(
        prior.is_none_or(|mut rows| rows.next().is_none()),
        PgError::new("missing publication membership")
    );
    Ok(())
}

// Bind the physical catalog tuple versions too. ALTER ... SET followed
// by restoration still replaces pg_publication or pg_publication_rel.
// Schema-only memberships lack this per-relation proof and are gated.
// PG15+ expands unrestricted attnames in the view. Check both the
// effective projection and the nullable pg_publication_rel.prattrs.
// to_jsonb keeps this query valid on PG14, before either column existed.
async fn contract(
    client: &tokio_postgres::Client,
    s: &Source,
    mut visit: impl FnMut(&str, u32, &str) -> Result<()>,
) -> Result<()> {
    let mut names = s.table_names()?;
    names.sort_unstable();
    let params: [&(dyn tokio_postgres::types::ToSql + Sync); 3] =
        [&s.publication, &s.namespace, &names];
    let rows=client.query_raw("SELECT c.relname,c.oid,
        p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate,
        (to_jsonb(v)->>'rowfilter') IS NULL AND (to_jsonb(pr)->>'prqual') IS NULL,
        (to_jsonb(pr)->>'prattrs') IS NULL AND (p.puballtables OR pr.oid IS NOT NULL OR (to_jsonb(v)->>'attnames') IS NULL OR to_jsonb(v)->'attnames'=cols.names),
        json_build_array(p.oid,p.xmin::text,p.ctid::text,pr.oid,pr.xmin::text,pr.ctid::text,
            c.oid,c.relreplident,cols.attrs,pk.oid,i.indexrelid,i.indkey[0:i.indnkeyatts-1],
            i.indclass,i.indcollation,i.indoption)::text,
        COALESCE(cols.supported, true),
        (i.indexrelid IS NOT NULL),
        COALESCE(i.indisvalid AND i.indisunique AND i.indimmediate AND NOT pk.condeferrable,false),
        NOT c.relrowsecurity OR role.rolsuper OR role.rolbypassrls OR
            (NOT c.relforcerowsecurity AND pg_has_role(c.relowner,'USAGE')),
        c.relkind::text,
        c.relispartition,
        c.relreplident::text,
        p.pubviaroot,
        (v.tablename IS NOT NULL),
        EXISTS(
            SELECT 1 FROM pg_inherits ih
            JOIN pg_class p2 ON p2.oid = ih.inhparent
            WHERE ih.inhrelid = c.oid AND p2.relkind <> 'p'
        ) OR EXISTS(
            SELECT 1 FROM pg_inherits ih
            JOIN pg_class ch ON ch.oid = ih.inhrelid
            WHERE ih.inhparent = c.oid AND NOT ch.relispartition
        ),
        EXISTS(
            SELECT 1 FROM pg_inherits ih
            JOIN pg_class ch ON ch.oid = ih.inhrelid
            WHERE ih.inhparent = c.oid AND ch.relkind = 'p'
        ),
        p.puballtables OR pr.oid IS NOT NULL,
        CASE WHEN c.relkind = 'r' THEN
            (SELECT ic.relname
             FROM pg_index ui
             JOIN pg_class ic ON ic.oid = ui.indexrelid
             WHERE ui.indrelid = c.oid
               AND ui.indisunique AND ui.indisvalid AND ui.indimmediate
               AND ui.indpred IS NULL
               AND NOT EXISTS (
                   SELECT 1 FROM pg_constraint ucon WHERE ucon.conindid = ui.indexrelid
               )
               AND ui.indnkeyatts > 0
               AND NOT EXISTS (
                   SELECT 1
                   FROM unnest(ui.indkey[0:ui.indnkeyatts-1]) AS k(attnum)
                   LEFT JOIN pg_attribute ua ON ua.attrelid = c.oid AND ua.attnum = k.attnum
                   WHERE k.attnum <= 0 OR ua.attnum IS NULL OR NOT ua.attnotnull OR ua.attisdropped OR ua.attgenerated <> '' OR ua.atttypid NOT IN (17, 20, 21, 23, 25, 1043, 1082, 1114, 1184, 2950)
               )
             ORDER BY ic.relname
             LIMIT 1)
        ELSE NULL END
        FROM pg_publication p
        JOIN pg_namespace n ON n.nspname = $2
        JOIN pg_class c ON c.relnamespace = n.oid AND c.relname::text = ANY($3::text[])
        LEFT JOIN pg_publication_rel pr ON pr.prpubid = p.oid AND pr.prrelid = c.oid
        LEFT JOIN pg_publication_tables v ON v.pubname = p.pubname AND v.schemaname = n.nspname AND v.tablename = c.relname
        JOIN pg_roles role ON role.rolname = current_user
        LEFT JOIN pg_index i ON i.indrelid = c.oid AND i.indisprimary
        LEFT JOIN pg_constraint pk ON pk.conrelid = c.oid AND pk.contype = 'p' AND pk.conindid = i.indexrelid
        CROSS JOIN LATERAL (SELECT COALESCE(jsonb_agg(a.attname ORDER BY a.attnum), '[]'::jsonb) names,
          COALESCE(jsonb_agg(jsonb_build_array(a.attnum,a.attname,a.atttypid,a.atttypmod) ORDER BY a.attnum), '[]'::jsonb) attrs,
          bool_and(a.attgenerated='') supported
          FROM pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped) cols
        WHERE p.pubname=$1
        ORDER BY c.relname::text COLLATE \"C\"",params).await
        .map_err(|e| raise_tokio_postgres(e, "failed to query source publication contract"))?;
    pin_mut!(rows);
    let mut selected = names.iter();
    while let Some(row) = rows
        .try_next()
        .await
        .map_err(|e| raise_tokio_postgres(e, "failed to stream source publication contract rows"))?
    {
        let name: &str = row
            .try_get(0)
            .or_raise(|| PgError::new("failed to decode contract table name"))?;
        ensure!(
            selected.next().is_some_and(|n| n == name),
            PgError::new("missing or duplicate publication membership")
        );
        let relkind: &str = row
            .try_get(10)
            .or_raise(|| PgError::new("failed to decode relkind"))?;
        let relispartition: bool = row.get(11);
        let replident: &str = row
            .try_get(12)
            .or_raise(|| PgError::new("failed to decode relreplident"))?;
        let pubviaroot: bool = row.get(13);
        let in_pub_tables: bool = row.get(14);
        let legacy_inheritance: bool = row.get(15);
        let has_subpartitions: bool = row.get(16);
        let explicit_or_all_tables: bool = row.get(17);
        let candidate_uniq_idx: Option<&str> = row
            .try_get(18)
            .or_raise(|| PgError::new("failed to decode candidate unique index"))?;
        ensure!(
            !relispartition,
            PgError::new(format!(
                "direct replication of partition child \"{}\".\"{name}\" is not supported; replicate the partitioned root table with publish_via_partition_root = true",
                s.namespace
            ))
        );
        ensure!(
            explicit_or_all_tables || in_pub_tables,
            PgError::new(format!(
                "missing publication membership for \"{}\".\"{name}\" in publication \"{}\"",
                s.namespace, s.publication
            ))
        );
        if relkind == "p" {
            ensure!(
                pubviaroot,
                partitioned_via_root_error(&s.namespace, name, &s.publication)
            );
            ensure!(
                !has_subpartitions,
                PgError::new(format!(
                    "multilevel sub-partitioned table \"{}\".\"{name}\" is not supported (single-level partitioning only)",
                    s.namespace
                ))
            );
        } else {
            ensure!(
                relkind == "r",
                PgError::new(format!(
                    "unsupported relation kind '{relkind}' for \"{}\".\"{name}\" (expected regular or partitioned table)",
                    s.namespace
                ))
            );
        }
        ensure!(
            !legacy_inheritance,
            PgError::new(format!(
                "traditional pg_inherits inheritance is not supported for \"{}\".\"{name}\"",
                s.namespace
            ))
        );
        ensure!(
            in_pub_tables,
            PgError::new("missing or duplicate publication membership")
        );
        ensure!(
            explicit_or_all_tables,
            PgError::new("explicit table membership or FOR ALL TABLES required")
        );
        ensure!(
            row.get::<_, bool>(2),
            PgError::new("publication requires INSERT, UPDATE, DELETE and TRUNCATE")
        );
        ensure!(
            row.get::<_, bool>(3),
            PgError::new(format!("unsupported publication row filter for {name}"))
        );
        ensure!(
            row.get::<_, bool>(4),
            PgError::new(format!("unsupported publication column list for {name}"))
        );
        ensure!(
            row.get::<_, bool>(6),
            PgError::new(format!("unsupported generated column for {name}"))
        );
        ensure!(
            row.get::<_, bool>(7),
            missing_pk_error(&s.namespace, name, replident, candidate_uniq_idx)
        );
        ensure!(
            row.get::<_, bool>(8),
            PgError::new(format!(
                "valid immediate non-deferrable primary key required for {name}"
            ))
        );
        ensure!(
            matches!(replident, "d" | "f"),
            PgError::new(format!(
                "unsupported replica identity '{replident}' for \"{}\".\"{name}\" (expected DEFAULT or FULL)",
                s.namespace
            ))
        );
        ensure!(
            row.get::<_, bool>(9),
            PgError::new(format!("RLS prevents complete visibility of {name}"))
        );
        let evidence: &str = row
            .try_get(5)
            .or_raise(|| PgError::new(format!("failed to decode slot attributes for {name}")))?;
        ensure!(
            evidence.len() <= 1 << 20,
            PgError::new(format!("oversized slot attributes for {name}"))
        );
        visit(name, row.get(1), evidence)?;
    }
    ensure!(
        selected.next().is_none(),
        PgError::new("missing publication membership")
    );
    Ok(())
}
const BOOTSTRAP_TIMEOUT: Duration = Duration::from_secs(10);

// Dropping a Client alone can leave its driver waiting for a blocked
// query. Own the driver so cancellation always closes the guard socket.
struct SnapshotGuard {
    client: tokio_postgres::Client,
    driver: tokio::task::AbortHandle,
}
impl Drop for SnapshotGuard {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

/// Export and its pre-export relation locks travel together.
pub struct LockedSnapshot {
    export: (u64, String),
    guard: SnapshotGuard,
}
impl LockedSnapshot {
    pub fn lsn(&self) -> u64 {
        self.export.0
    }
}

pub struct Replication {
    reader: PayloadReader,
    feedback: Feedback,
    pub source: Source,
    streaming: bool,
}
pub fn lsn_text(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn as u32)
}
pub fn parse_lsn(s: &str) -> Result<u64> {
    let (hi, lo) = s
        .split_once('/')
        .ok_or_raise(|| PgError::new("invalid LSN"))?;
    let hi = u32::from_str_radix(hi, 16)
        .or_raise(|| PgError::new(format!("invalid LSN high part in '{s}'")))?;
    let lo = u32::from_str_radix(lo, 16)
        .or_raise(|| PgError::new(format!("invalid LSN low part in '{s}'")))?;
    Ok((hi as u64) << 32 | lo as u64)
}
impl Replication {
    pub async fn connect(source: Source, password: &str) -> Result<Self> {
        Self::connect_limited(source, password, DEFAULT_MAX_WIRE_FRAME_BYTES).await
    }
    pub async fn connect_limited(
        source: Source,
        password: &str,
        max_wire_frame_bytes: u32,
    ) -> Result<Self> {
        validate_wire_limit(max_wire_frame_bytes)?;
        source.table_names()?;
        for id in [&source.slot, &source.publication, &source.namespace] {
            identifier(id)?;
        }
        let (reader, writer) = tokio::io::split(source.connect_socket().await?);
        let mut conn = Self {
            reader: PayloadReader::new(reader, max_wire_frame_bytes)?,
            feedback: Feedback::new(writer),
            source,
            streaming: false,
        };
        let s = &conn.source;
        let mut startup = BytesMut::new();
        startup.put_u32(196608);
        startup.extend_from_slice(
            format!(
                "user\0{}\0database\0{}\0replication\0database\0client_encoding\0UTF8\0\0",
                s.user, s.database
            )
            .as_bytes(),
        );
        conn.feedback.send(None, &startup).await?;
        let mut sasl = None;
        loop {
            let (tag, b) = conn.reader.recv().await?;
            match tag {
                b'Z' => return Ok(conn),
                b'R' => {
                    let mut r = Reader(&b);
                    let mut reply = BytesMut::new();
                    match r.int()? {
                        0 => continue,
                        3 => {
                            reply.extend_from_slice(password.as_bytes());
                            reply.put_u8(0);
                        }
                        5 => {
                            let salt = <[u8; 4]>::try_from(r.take(4)?)
                                .or_raise(|| PgError::new("invalid MD5 salt length"))?;
                            let hash =
                                md5_hash(conn.source.user.as_bytes(), password.as_bytes(), salt);
                            reply.extend_from_slice(hash.as_bytes());
                            reply.put_u8(0);
                        }
                        10 => {
                            let state = ScramSha256::new(
                                password.as_bytes(),
                                ChannelBinding::unsupported(),
                            );
                            reply.extend_from_slice(b"SCRAM-SHA-256\0");
                            reply.put_u32(state.message().len() as u32);
                            reply.extend_from_slice(state.message());
                            sasl = Some(state);
                        }
                        11 => {
                            let state = sasl
                                .as_mut()
                                .ok_or_raise(|| PgError::new("missing SCRAM"))?;
                            state
                                .update(r.0)
                                .or_raise(|| PgError::new("SCRAM server challenge failed"))?;
                            reply.extend_from_slice(state.message())
                        }
                        12 => {
                            sasl.take()
                                .ok_or_raise(|| PgError::new("missing SCRAM"))?
                                .finish(r.0)
                                .or_raise(|| {
                                    PgError::new("SCRAM server final verification failed")
                                })?;
                            continue;
                        }
                        code => bail!(PgError::new(format!("unsupported authentication {code}"))),
                    }
                    conn.feedback.send(Some(b'p'), &reply).await?;
                }
                _ => {}
            }
        }
    }
    async fn sql(&self, password: &str) -> Result<tokio_postgres::Client> {
        Ok(self.sql_connection(password).await?.0)
    }
    async fn sql_connection(
        &self,
        password: &str,
    ) -> Result<(tokio_postgres::Client, tokio::task::AbortHandle)> {
        let s = &self.source;
        let (client, connection) = tokio_postgres::Config::new()
            .host(&s.host)
            .port(s.port)
            .dbname(&s.database)
            .user(&s.user)
            .password(password)
            .ssl_mode(s.sslmode.unwrap_or_default().into())
            .connect(tokio_postgres_rustls::MakeRustlsConnect::new(
                s.tls_config()?,
            ))
            .await
            .map_err(|e| {
                raise_tokio_postgres(
                    e,
                    format!(
                        "failed to connect SQL session to {}:{}/{}",
                        s.host, s.port, s.database
                    ),
                )
            })?;
        Ok((client, tokio::spawn(connection).abort_handle()))
    }
    /// Keep the supplied credits through COPY and the last certification.
    pub async fn lineage(
        &mut self,
        password: &str,
        mut charge: impl FnMut(usize) -> Result<()>,
    ) -> Result<Lineage> {
        self.feedback.send(Some(b'Q'), b"IDENTIFY_SYSTEM\0").await?;
        let mut identity = None;
        loop {
            let (tag, b) = self.reader.recv().await?;
            match tag {
                b'D' => {
                    let mut r = Reader(&b);
                    r.short()?;
                    let sysid = std::str::from_utf8(r.bytes()?)
                        .or_raise(|| PgError::new("invalid UTF-8 in IDENTIFY_SYSTEM systemid"))?
                        .to_owned();
                    let timeline = std::str::from_utf8(r.bytes()?)
                        .or_raise(|| PgError::new("invalid UTF-8 in IDENTIFY_SYSTEM timeline"))?
                        .parse::<u32>()
                        .or_raise(|| PgError::new("invalid IDENTIFY_SYSTEM timeline"))?;
                    identity = Some((sysid, timeline));
                }
                b'Z' => break,
                _ => {}
            }
        }
        let (system_id, timeline) =
            identity.ok_or_raise(|| PgError::new("missing system identity"))?;
        let s = &self.source;
        let client = self.sql(password).await?;
        let database_oid = client
            .query_one(
                "SELECT oid FROM pg_database WHERE datname=current_database()",
                &[],
            )
            .await
            .or_raise(|| PgError::new("failed to query database oid"))?
            .get(0);
        charge(contract_buffer_bytes(s.tables.as_ref().map_or(1, Vec::len)))?;
        let mut tables = std::collections::BTreeMap::new();
        let mut attributes = Attributes::new();
        contract(&client, s, |name, oid, evidence| {
            // Both BTreeMap entries and their keys, plus the owned evidence.
            charge(contract_entry_bytes(name, evidence))?;
            tables.insert(name.to_owned(), oid);
            attributes.insert(name.to_owned(), evidence.to_owned());
            Ok(())
        })
        .await?;
        let mut partition_leaves = std::collections::BTreeMap::<u32, Vec<u32>>::new();
        let oids: Vec<u32> = tables.values().copied().collect();
        if !oids.is_empty() {
            let leaf_rows = client
                .query(
                    "SELECT ih.inhparent, ih.inhrelid
                     FROM pg_inherits ih
                     JOIN pg_class p ON p.oid = ih.inhparent
                     JOIN pg_class ch ON ch.oid = ih.inhrelid
                     WHERE ih.inhparent = ANY($1::oid[])
                       AND p.relkind = 'p'
                       AND ch.relispartition
                     ORDER BY ih.inhparent, ih.inhrelid",
                    &[&oids],
                )
                .await
                .or_raise(|| PgError::new("failed to query partition leaf OIDs"))?;
            for row in leaf_rows {
                let parent: u32 = row.get(0);
                let child: u32 = row.get(1);
                partition_leaves.entry(parent).or_default().push(child);
            }
        }
        // PG14-16 do not expose invalidation_reason. Missing columns
        // are NULL through to_jsonb, while wal_status is always required.
        let slot = if let Some(row) = client
            .query_opt(
                "SELECT active, plugin, database, confirmed_flush_lsn::text,
             restart_lsn::text, wal_status, to_jsonb(s)->>'invalidation_reason', safe_wal_size
             FROM pg_replication_slots s WHERE slot_name=$1",
                &[&s.slot],
            )
            .await
            .or_raise(|| PgError::new(format!("failed to inspect replication slot '{}'", s.slot)))?
        {
            let plugin: String = row
                .try_get(1)
                .or_raise(|| PgError::new("failed to decode slot plugin"))?;
            let database: String = row
                .try_get(2)
                .or_raise(|| PgError::new("failed to decode slot database"))?;
            ensure!(
                !row.get::<_, bool>(0) && plugin == "pgoutput" && database == s.database,
                PgError::new("active or incompatible slot")
            );
            let observed = SlotObservation {
                confirmed: parse_lsn(
                    row.get::<_, Option<&str>>(3)
                        .ok_or_raise(|| PgError::new("missing slot confirmation"))?,
                )?,
                restart: row.get::<_, Option<&str>>(4).map(parse_lsn).transpose()?,
                wal_status: row.get(5),
                invalidation_reason: row.get(6),
                safe_wal_size: row.get(7),
            };
            observed.validate()?;
            Some(observed)
        } else {
            None
        };
        Ok(Lineage {
            system_id,
            timeline,
            database_oid,
            tables,
            slot,
            attributes,
            partition_leaves,
        })
    }
    pub async fn certification(
        &self,
        password: &str,
        attributes: Attributes,
    ) -> Result<Certification> {
        let cert = Certification {
            source: self.source.clone(),
            client: self.sql(password).await?,
            contract: std::sync::Mutex::new((self.source.clone(), attributes)),
        };
        cert.verify().await?;
        Ok(cert)
    }
    // Import must be the first snapshot-taking operation on the COPY
    // connection. Hold ACCESS SHARE in a separate read-only transaction
    // (no assigned XID for logical slot creation to wait on).
    async fn protect_snapshot(&self, password: &str) -> Result<SnapshotGuard> {
        timeout(BOOTSTRAP_TIMEOUT, async {
            let (client, driver) = self.sql_connection(password).await?;
            let guard = SnapshotGuard { client, driver };
            guard
                .client
                .batch_execute("BEGIN READ ONLY; SET LOCAL lock_timeout = '8s'")
                .await
                .or_raise(|| PgError::new("failed to start snapshot guard transaction"))?;
            // table_names validates the entire set before we send any LOCK.
            identifier(&self.source.namespace)?;
            let relations = self
                .source
                .table_names()?
                .iter()
                .map(|name| format!(r#""{}"."{name}""#, self.source.namespace))
                .collect::<Vec<_>>()
                .join(", ");
            guard
                .client
                .batch_execute(&format!("LOCK TABLE {relations} IN ACCESS SHARE MODE"))
                .await
                .or_raise(|| PgError::new("failed to acquire snapshot guard ACCESS SHARE lock"))?;
            Ok(guard)
        })
        .await
        .or_raise(|| PgError::new("snapshot guard acquisition timed out"))?
    }
    pub async fn create_owned_slot(&mut self, password: &str) -> Result<LockedSnapshot> {
        self.guarded_export(password, &self.source.slot.clone())
            .await
    }
    async fn guarded_export(&mut self, password: &str, spec: &str) -> Result<LockedSnapshot> {
        let guard = self.protect_snapshot(password).await?;
        let result = timeout(BOOTSTRAP_TIMEOUT, self.export_slot(spec))
            .await
            .or_raise(|| PgError::new("snapshot slot export timed out"))
            .and_then(|r| r);
        match result {
            Ok(export) => Ok(LockedSnapshot { export, guard }),
            Err(error) => {
                // Release the guard before returning even if the export
                // backend is waiting on the very XID blocked by our locks.
                let _ = timeout(
                    Duration::from_secs(1),
                    guard.client.batch_execute("ROLLBACK"),
                )
                .await;
                Err(error)
            }
        }
    }
    async fn export_slot(&mut self, spec: &str) -> Result<(u64, String)> {
        // Cancel XID lock waits server-side before the application deadline.
        // Closing a socket alone may leave CREATE running until the XID ends.
        self.feedback
            .send(Some(b'Q'), b"SET lock_timeout = '8s'\0")
            .await?;
        while self.reader.recv().await?.0 != b'Z' {}
        let q = format!("CREATE_REPLICATION_SLOT {spec} LOGICAL pgoutput EXPORT_SNAPSHOT\0");
        self.feedback.send(Some(b'Q'), q.as_bytes()).await?;
        let mut slot = None;
        loop {
            let (tag, b) = self.reader.recv().await?;
            match tag {
                b'D' => {
                    let mut r = Reader(&b);
                    r.short()?;
                    r.bytes()?;
                    let lsn =
                        parse_lsn(std::str::from_utf8(r.bytes()?).or_raise(|| {
                            PgError::new("invalid UTF-8 in slot consistent_point")
                        })?)?;
                    let snapshot_id = std::str::from_utf8(r.bytes()?)
                        .or_raise(|| PgError::new("invalid UTF-8 in exported snapshot id"))?
                        .to_owned();
                    slot = Some((lsn, snapshot_id));
                }
                b'Z' => break,
                _ => {}
            }
        }
        let (lsn, id) = slot.ok_or_raise(|| PgError::new("no exported snapshot"))?;
        ensure!(
            id.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-'),
            PgError::new("invalid snapshot id")
        );
        Ok((lsn, id))
    }
    pub async fn snapshot(&mut self, password: &str) -> Result<(u64, Relation, Vec<PgTuple>)> {
        ensure!(
            self.source.table_names()?.len() == 1,
            PgError::new("snapshot requires one table")
        );
        let (lsn, tables) = self.snapshot_tables(password).await?;
        let (rel, rows) = tables
            .into_iter()
            .next()
            .ok_or_raise(|| PgError::new("missing snapshot"))?;
        Ok((lsn, rel, rows))
    }

    /// Import one slot snapshot into one SQL transaction for the entire publication subset.
    pub async fn snapshot_tables(
        &mut self,
        password: &str,
    ) -> Result<(u64, Vec<(Relation, Vec<PgTuple>)>)> {
        self.copy_snapshot(password, None, &self.source.table_names()?, None)
            .await
    }
    pub async fn copy_snapshot(
        &mut self,
        password: &str,
        owned: Option<LockedSnapshot>,
        names: &[String],
        expected: Option<&Attributes>,
    ) -> Result<(u64, Vec<(Relation, Vec<PgTuple>)>)> {
        let (lsn, tables) = self
            .copy_snapshot_admitted(password, owned, names, expected, |_| Ok(()))
            .await?;
        Ok((
            lsn,
            tables
                .into_iter()
                .map(|(rel, rows, ())| (rel, rows))
                .collect(),
        ))
    }

    /// Keep a separate reservation for each decoded table until its rows
    /// are consumed, without extending the SQL transaction into publication.
    pub async fn copy_snapshot_admitted<T>(
        &mut self,
        password: &str,
        owned: Option<LockedSnapshot>,
        names: &[String],
        expected: Option<&Attributes>,
        reserve: impl Fn(usize) -> Result<T>,
    ) -> Result<(u64, Vec<(Relation, Vec<PgTuple>, T)>)> {
        let s = &self.source;
        let client = self.sql(password).await?;
        let exists = client
            .query_opt(
                "SELECT active, plugin, database FROM pg_replication_slots WHERE slot_name=$1",
                &[&s.slot],
            )
            .await
            .or_raise(|| PgError::new(format!("failed to query replication slot '{}'", s.slot)))?;
        // An interrupted bootstrap can leave a persistent slot without an Iceberg
        // head. Export a fresh consistent point without dropping or rewinding it.
        let persistent_export = owned.is_some() || exists.is_none();
        let mut temporary;
        let LockedSnapshot {
            export: (lsn, id),
            guard,
        } = if let Some(snapshot) = owned {
            snapshot
        } else if let Some(row) = exists {
            let plugin: String = row
                .try_get(1)
                .or_raise(|| PgError::new("failed to decode slot plugin"))?;
            let database: String = row
                .try_get(2)
                .or_raise(|| PgError::new("failed to decode slot database"))?;
            ensure!(
                !row.get::<_, bool>(0) && plugin == "pgoutput" && database == s.database,
                PgError::new("incompatible or active replication slot")
            );
            temporary = Self::connect_limited(s.clone(), password, self.reader.limit).await?;
            temporary
                .guarded_export(
                    password,
                    &format!("postberg_{} TEMPORARY", uuid::Uuid::new_v4().simple()),
                )
                .await?
        } else {
            self.create_owned_slot(password).await?
        };
        client
            .batch_execute(&format!(
                "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT '{id}'"
            ))
            .await
            .or_raise(|| PgError::new("failed to import exported snapshot"))?;
        let s = &self.source;
        client
            .batch_execute("SET LOCAL row_security = off")
            .await
            .or_raise(|| PgError::new("failed to disable row_security for COPY"))?;
        for name in names {
            identifier(name)?;
            client
                .batch_execute(&format!(
                    "LOCK TABLE \"{}\".\"{}\" IN ACCESS SHARE MODE NOWAIT",
                    s.namespace, name
                ))
                .await
                .or_raise(|| {
                    PgError::new(format!(
                        "failed to lock table \"{}\".\"{name}\" before COPY",
                        s.namespace
                    ))
                })?;
        }
        verify_contract(&client, s, expected)
            .await
            .or_raise(|| PgError::new("source contract changed before COPY"))?;
        let mut tables = Vec::with_capacity(names.len());
        let mut budget = 128usize << 20;
        for name in names {
            // CopyData, binary field scratch and decoded rows can coexist.
            // Only the rows (including tuple overhead) survive this COPY.
            let before = budget;
            let copy = reserve(3 * before)?;
            let (schema, rows) = self.copy_table(&client, name.clone(), &mut budget).await?;
            drop(copy);
            tables.push((schema, rows, reserve(before - budget)?));
        }
        // Fail closed if the guard connection died during the handoff.
        guard
            .client
            .batch_execute("COMMIT")
            .await
            .or_raise(|| PgError::new("failed to commit snapshot guard transaction"))?;
        client
            .batch_execute("COMMIT")
            .await
            .or_raise(|| PgError::new("failed to commit COPY transaction"))?;
        if persistent_export {
            // The next replication command ends the exported snapshot.
            // Restore session defaults before logical decoding starts.
            self.feedback
                .send(Some(b'Q'), b"RESET lock_timeout\0")
                .await?;
            while self.reader.recv().await?.0 != b'Z' {}
        }
        Ok((lsn, tables))
    }

    async fn copy_table(
        &self,
        client: &tokio_postgres::Client,
        name: String,
        budget: &mut usize,
    ) -> Result<(Relation, Vec<PgTuple>)> {
        let s = &self.source;
        let table = format!("\"{}\".\"{}\"", s.namespace, name);
        let cols=client.query("SELECT a.attrelid, COALESCE(pg_relation_filenode(a.attrelid), 0), c.relkind::text, c.relreplident::text, a.attnum, a.attname, a.atttypid, a.atttypmod,
          EXISTS(SELECT 1 FROM pg_index i WHERE i.indrelid=a.attrelid AND i.indisprimary AND a.attnum=ANY(i.indkey[0:i.indnkeyatts-1])),
          COALESCE((SELECT i.indkey[0:i.indnkeyatts-1]::int2[] FROM pg_index i WHERE i.indrelid=a.attrelid AND i.indisprimary LIMIT 1), ARRAY[]::int2[])
          FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid WHERE a.attrelid=$1::text::regclass AND a.attnum>0 AND NOT a.attisdropped AND a.attgenerated='' ORDER BY a.attnum",&[&table]).await
          .or_raise(|| PgError::new(format!("failed to query columns for {table}")))?;
        let first = cols
            .first()
            .ok_or_raise(|| PgError::new("missing source table"))?;
        let is_partitioned = first.get::<_, &str>(2) == "p";
        let identity = first
            .get::<_, &str>(3)
            .as_bytes()
            .first()
            .copied()
            .unwrap_or(b'd');
        let rel = Relation {
            id: first.get(0),
            namespace: s.namespace.clone(),
            name,
            identity,
            columns: cols
                .iter()
                .enumerate()
                .map(|(i, r)| Column {
                    name: r.get(5),
                    oid: r.get(6),
                    typmod: r.get(7),
                    key: r.get(8),
                    id: i as i32 + 1,
                    attnum: r.get(4),
                    initial_default: None,
                })
                .collect(),
            attnum_field_ids: std::collections::BTreeMap::new(),
            relfilenode: Some(first.get(1)),
            pk_attnums: first.get(9),
        };
        ensure!(
            rel.columns.iter().any(|c| c.key),
            PgError::new("primary key required")
        );
        let _ = rel.pk_column_indices()?;
        // Enforce wire frame and decoded memory limits directly during the single
        // streaming binary COPY pass without a redundant pre-COPY `record_send` table scan.
        let overhead = rel.columns.len() * std::mem::size_of::<PgValue>() + 64;
        let copy_sql = if is_partitioned {
            let col_list = rel
                .columns
                .iter()
                .map(|c| quote_ident(&c.name))
                .collect::<Vec<_>>()
                .join(", ");
            format!("COPY (SELECT {col_list} FROM {table}) TO STDOUT (FORMAT binary)")
        } else {
            format!("COPY {table} TO STDOUT (FORMAT binary)")
        };
        let stream = client.copy_out(&copy_sql).await.map_err(|e| {
            raise_tokio_postgres(e, format!("failed to start binary COPY for {table}"))
        })?;
        pin_mut!(stream);
        let mut rows = Vec::new();
        let mut decoder =
            CopyBinaryStreamDecoder::new(&rel, self.reader.limit as usize, MAX_BOOTSTRAP_ROW_BYTES);
        // COPY OUT returns CopyData frames; decode incrementally across any chunk split.
        while let Some(chunk) = stream.try_next().await.map_err(|e| {
            raise_tokio_postgres(e, format!("failed reading binary COPY stream for {table}"))
        })? {
            *budget = budget
                .checked_sub(chunk.len())
                .ok_or_raise(|| PgError::new("initial COPY exceeds 128 MiB admission limit"))?;
            decoder.push_chunk(&chunk, |row, _row_wire| {
                *budget = budget
                    .checked_sub(overhead)
                    .ok_or_raise(|| PgError::new("initial COPY exceeds 128 MiB admission limit"))?;
                rows.push(row);
                Ok(true)
            })?;
        }
        decoder.finish()?;
        Ok((rel, rows))
    }

    /// Stream initial COPY for all `names` under one consistent exported snapshot
    /// in bounded chunks, invoking `on_chunk(table_idx, lsn, &rel, rows, is_final)`
    /// so arbitrarily large tables bootstrap within a tight memory ceiling.
    #[expect(
        clippy::too_many_arguments,
        reason = "streaming snapshot bootstrap passes explicit snapshot guard, chunk caps, and callbacks"
    )]
    pub async fn copy_snapshot_streaming<T>(
        &mut self,
        password: &str,
        owned: Option<LockedSnapshot>,
        names: &[String],
        expected: Option<&Attributes>,
        chunk_max_bytes: usize,
        chunk_max_rows: usize,
        reserve: impl Fn(usize) -> Result<T>,
        mut on_chunk: impl FnMut(usize, u64, &Relation, Vec<PgTuple>, bool) -> Result<()>,
    ) -> Result<u64> {
        ensure!(
            chunk_max_bytes > 0 && chunk_max_rows > 0,
            PgError::new("streaming COPY chunk limits must be positive")
        );
        let s = &self.source;
        let client = self.sql(password).await?;
        let exists = client
            .query_opt(
                "SELECT active, plugin, database FROM pg_replication_slots WHERE slot_name=$1",
                &[&s.slot],
            )
            .await
            .or_raise(|| PgError::new(format!("failed to query replication slot '{}'", s.slot)))?;
        let persistent_export = owned.is_some() || exists.is_none();
        let mut temporary;
        let LockedSnapshot {
            export: (lsn, id),
            guard,
        } = if let Some(snapshot) = owned {
            snapshot
        } else if let Some(row) = exists {
            let plugin: String = row
                .try_get(1)
                .or_raise(|| PgError::new("failed to decode slot plugin"))?;
            let database: String = row
                .try_get(2)
                .or_raise(|| PgError::new("failed to decode slot database"))?;
            ensure!(
                !row.get::<_, bool>(0) && plugin == "pgoutput" && database == s.database,
                PgError::new("incompatible or active replication slot")
            );
            temporary = Self::connect_limited(s.clone(), password, self.reader.limit).await?;
            temporary
                .guarded_export(
                    password,
                    &format!("postberg_{} TEMPORARY", uuid::Uuid::new_v4().simple()),
                )
                .await?
        } else {
            self.create_owned_slot(password).await?
        };
        client
            .batch_execute(&format!(
                "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT '{id}'"
            ))
            .await
            .or_raise(|| PgError::new("failed to import exported snapshot"))?;
        let s = &self.source;
        client
            .batch_execute("SET LOCAL row_security = off")
            .await
            .or_raise(|| PgError::new("failed to disable row_security for COPY"))?;
        for name in names {
            identifier(name)?;
            client
                .batch_execute(&format!(
                    "LOCK TABLE \"{}\".\"{}\" IN ACCESS SHARE MODE NOWAIT",
                    s.namespace, name
                ))
                .await
                .or_raise(|| {
                    PgError::new(format!(
                        "failed to lock table \"{}\".\"{name}\" before COPY",
                        s.namespace
                    ))
                })?;
        }
        verify_contract(&client, s, expected)
            .await
            .or_raise(|| PgError::new("source contract changed before COPY"))?;
        for (idx, name) in names.iter().enumerate() {
            self.copy_table_streaming(
                &client,
                name.clone(),
                idx,
                lsn,
                chunk_max_bytes,
                chunk_max_rows,
                &reserve,
                &mut on_chunk,
            )
            .await?;
        }
        guard
            .client
            .batch_execute("COMMIT")
            .await
            .or_raise(|| PgError::new("failed to commit snapshot guard transaction"))?;
        client
            .batch_execute("COMMIT")
            .await
            .or_raise(|| PgError::new("failed to commit COPY transaction"))?;
        if persistent_export {
            self.feedback
                .send(Some(b'Q'), b"RESET lock_timeout\0")
                .await?;
            while self.reader.recv().await?.0 != b'Z' {}
        }
        Ok(lsn)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "internal COPY chunk streamer threads table metadata, chunk bounds, and callbacks"
    )]
    async fn copy_table_streaming<T>(
        &self,
        client: &tokio_postgres::Client,
        name: String,
        table_idx: usize,
        lsn: u64,
        chunk_max_bytes: usize,
        chunk_max_rows: usize,
        reserve: &impl Fn(usize) -> Result<T>,
        on_chunk: &mut impl FnMut(usize, u64, &Relation, Vec<PgTuple>, bool) -> Result<()>,
    ) -> Result<()> {
        let s = &self.source;
        let table = format!("\"{}\".\"{}\"", s.namespace, name);
        let cols = client
            .query(
                "SELECT a.attrelid, COALESCE(pg_relation_filenode(a.attrelid), 0), c.relkind::text, c.relreplident::text, a.attnum, a.attname, a.atttypid, a.atttypmod,
                  EXISTS(SELECT 1 FROM pg_index i WHERE i.indrelid=a.attrelid AND i.indisprimary AND a.attnum=ANY(i.indkey[0:i.indnkeyatts-1])),
                  COALESCE((SELECT i.indkey[0:i.indnkeyatts-1]::int2[] FROM pg_index i WHERE i.indrelid=a.attrelid AND i.indisprimary LIMIT 1), ARRAY[]::int2[])
                  FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid WHERE a.attrelid=$1::text::regclass AND a.attnum>0 AND NOT a.attisdropped AND a.attgenerated='' ORDER BY a.attnum",
                &[&table],
            )
            .await
            .or_raise(|| PgError::new(format!("failed to query columns for {table}")))?;
        let first = cols
            .first()
            .ok_or_raise(|| PgError::new("missing source table"))?;
        let is_partitioned = first.get::<_, &str>(2) == "p";
        let identity = first
            .get::<_, &str>(3)
            .as_bytes()
            .first()
            .copied()
            .unwrap_or(b'd');
        let rel = Relation {
            id: first.get(0),
            namespace: s.namespace.clone(),
            name,
            identity,
            columns: cols
                .iter()
                .enumerate()
                .map(|(i, r)| Column {
                    name: r.get(5),
                    oid: r.get(6),
                    typmod: r.get(7),
                    key: r.get(8),
                    id: i as i32 + 1,
                    attnum: r.get(4),
                    initial_default: None,
                })
                .collect(),
            attnum_field_ids: std::collections::BTreeMap::new(),
            relfilenode: Some(first.get(1)),
            pk_attnums: first.get(9),
        };
        ensure!(
            rel.columns.iter().any(|c| c.key),
            PgError::new("primary key required")
        );
        let _ = rel.pk_column_indices()?;
        // Enforce `max_wire_frame_bytes` and `MAX_BOOTSTRAP_ROW_BYTES` inline during the
        // single streaming binary COPY pass (no redundant pre-COPY `record_send` table scan).
        let overhead = rel.columns.len() * std::mem::size_of::<PgValue>() + 64;
        let _chunk_scratch = reserve(chunk_max_bytes.saturating_mul(3).max(1 << 20))?;
        let copy_sql = if is_partitioned {
            let col_list = rel
                .columns
                .iter()
                .map(|c| quote_ident(&c.name))
                .collect::<Vec<_>>()
                .join(", ");
            format!("COPY (SELECT {col_list} FROM {table}) TO STDOUT (FORMAT binary)")
        } else {
            format!("COPY {table} TO STDOUT (FORMAT binary)")
        };
        let stream = client.copy_out(&copy_sql).await.map_err(|e| {
            raise_tokio_postgres(e, format!("failed to start binary COPY for {table}"))
        })?;
        pin_mut!(stream);

        let mut rows = Vec::new();
        let mut chunk_bytes = 0usize;
        let mut decoder =
            CopyBinaryStreamDecoder::new(&rel, self.reader.limit as usize, MAX_BOOTSTRAP_ROW_BYTES);
        while let Some(chunk) = stream.try_next().await.map_err(|e| {
            raise_tokio_postgres(e, format!("failed reading binary COPY stream for {table}"))
        })? {
            let _jumbo_scratch = if chunk.len() > chunk_max_bytes {
                Some(reserve(
                    chunk
                        .len()
                        .saturating_sub(chunk_max_bytes)
                        .saturating_mul(3),
                )?)
            } else {
                None
            };
            decoder.push_chunk(&chunk, |decoded, row_wire| {
                let rb = row_wire.saturating_add(overhead);
                if !rows.is_empty()
                    && (chunk_bytes.saturating_add(rb) > chunk_max_bytes
                        || rows.len() >= chunk_max_rows)
                {
                    on_chunk(table_idx, lsn, &rel, std::mem::take(&mut rows), false)?;
                    chunk_bytes = 0;
                }
                chunk_bytes = chunk_bytes.saturating_add(rb);
                rows.push(decoded);
                if chunk_bytes >= chunk_max_bytes || rows.len() >= chunk_max_rows {
                    on_chunk(table_idx, lsn, &rel, std::mem::take(&mut rows), false)?;
                    chunk_bytes = 0;
                }
                Ok(true)
            })?;
        }
        decoder.finish()?;
        on_chunk(table_idx, lsn, &rel, rows, true)?;
        Ok(())
    }
    pub async fn start(&mut self, lsn: u64) -> Result<()> {
        let q = format!(
            "START_REPLICATION SLOT {} LOGICAL {} (proto_version '2', publication_names '{}', binary 'true', streaming 'on', messages 'true')\0",
            self.source.slot,
            lsn_text(lsn),
            self.source.publication
        );
        self.feedback.send(Some(b'Q'), q.as_bytes()).await?;
        loop {
            match self.reader.recv().await?.0 {
                b'W' => return Ok(()),
                b'N' => continue,
                t => bail!(PgError::new(format!("expected CopyBoth, got {t}"))),
            }
        }
    }
    /// Transfer the writer to an independent heartbeat task after START_REPLICATION.
    pub fn into_split(self) -> (PayloadReader, Feedback) {
        (self.reader, self.feedback)
    }

    /// Allow feedback during a pending read, including while waiting for the rest of a frame.
    pub fn split(&mut self) -> (&mut PayloadReader, &mut Feedback) {
        (&mut self.reader, &mut self.feedback)
    }

    pub async fn acknowledge(&mut self, lsn: u64) -> Result<()> {
        self.feedback.acknowledge(lsn).await
    }
    pub async fn next_frame(&mut self, durable: u64) -> Result<Frame> {
        let data = self.next_payload(durable).await?;
        let frame = decode(&data, self.streaming)?;
        match frame.event {
            Event::StreamStart { .. } => self.streaming = true,
            Event::StreamStop => self.streaming = false,
            _ => {}
        }
        Ok(frame)
    }
    pub async fn next_payload(&mut self, durable: u64) -> Result<bytes::Bytes> {
        loop {
            if let Some(payload) = self.reader.next_payload().await? {
                return Ok(payload);
            }
            self.acknowledge(durable).await?;
        }
    }
}

impl Feedback {
    pub fn new(output: impl tokio::io::AsyncWrite + Unpin + Send + 'static) -> Self {
        Self(Box::new(output))
    }
    async fn send(&mut self, tag: Option<u8>, b: &[u8]) -> Result<()> {
        let mut msg = BytesMut::new();
        if let Some(t) = tag {
            msg.put_u8(t)
        }
        let len = u32::try_from(b.len() + 4)
            .or_raise(|| PgError::new("replication message length exceeds u32"))?;
        msg.put_u32(len);
        msg.extend_from_slice(b);
        self.0
            .write_all(&msg)
            .await
            .or_raise(|| PgError::new("failed writing PostgreSQL replication message"))?;
        Ok(())
    }
    /// Never acknowledge a keepalive's walEnd. Only acknowledge a durable commit.
    pub async fn acknowledge(&mut self, lsn: u64) -> Result<()> {
        let mut b = BytesMut::new();
        b.put_u8(b'r');
        for _ in 0..3 {
            b.put_u64(lsn)
        }
        let elapsed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .or_raise(|| PgError::new("system clock precedes Unix epoch"))?;
        b.put_i64(elapsed.as_micros() as i64 - 946684800000000);
        b.put_u8(0);
        self.send(Some(b'd'), &b).await?;
        self.0
            .flush()
            .await
            .or_raise(|| PgError::new("failed flushing PostgreSQL replication status"))?;
        Ok(())
    }
}

impl PayloadReader {
    pub fn new(
        input: impl tokio::io::AsyncRead + Unpin + Send + 'static,
        limit: u32,
    ) -> Result<Self> {
        validate_wire_limit(limit)?;
        Ok(Self {
            input: Box::new(input),
            limit,
            progress: Arc::default(),
            streamed: false,
        })
    }

    /// Bytes received in transaction frames, observable during a pinned read.
    pub fn progress(&self) -> Arc<AtomicU64> {
        self.progress.clone()
    }

    async fn recv(&mut self) -> Result<(u8, Vec<u8>)> {
        let tag = self
            .input
            .read_u8()
            .await
            .or_raise(|| PgError::new("failed reading PostgreSQL backend frame tag"))?;
        let len = self
            .input
            .read_u32()
            .await
            .or_raise(|| PgError::new("failed reading PostgreSQL backend frame length"))?;
        ensure!(
            (4..=self.limit).contains(&len),
            PgError::new(format!(
                "backend length {len} outside max_wire_frame_bytes {}",
                self.limit
            ))
        );
        let mut b = vec![0; len as usize - 4];
        let mut filled = 0;
        let mut counted = 0;
        while filled < b.len() {
            let n = self
                .input
                .read(&mut b[filled..])
                .await
                .or_raise(|| PgError::new("failed reading PostgreSQL backend frame body"))?;
            ensure!(
                n > 0,
                PgError::new("unexpected EOF in backend frame")
                    .with_disconnect(PgDisconnectKind::UnexpectedEof)
            );
            filled += n;
            // XLogData has a 25-byte envelope. Wait for the pgoutput tag
            // (and Message flags) so notices, keepalives and unrelated
            // nontransactional logical messages cannot extend the deadline.
            if tag == b'd'
                && filled > 25
                && b[0] == b'w'
                && (b[25] != b'M' || self.streamed || (filled > 26 && b[26] & 1 != 0))
            {
                self.progress
                    .fetch_add((filled - counted) as u64, Ordering::Relaxed);
                counted = filled;
            }
        }
        if tag == b'E' {
            bail!(PgError::from_wire_error_response(&b));
        }
        Ok((tag, b))
    }

    /// A reply-requesting keepalive returns None so the caller can send its latest
    /// durable LSN. Keep this future pinned across timeouts to preserve partial reads.
    pub async fn next_payload(&mut self) -> Result<Option<bytes::Bytes>> {
        loop {
            let (tag, b) = self.recv().await?;
            if tag == b'N' {
                continue;
            }
            ensure!(tag == b'd', PgError::new("replication ended"));
            let mut r = Reader(&b);
            match r.byte()? {
                b'k' => {
                    r.take(16)?;
                    if r.byte()? != 0 {
                        return Ok(None);
                    }
                }
                b'w' => {
                    r.take(24)?;
                    match r.0.first() {
                        Some(b'S') => self.streamed = true,
                        Some(b'E') => self.streamed = false,
                        _ => {}
                    }
                    return Ok(Some(bytes::Bytes::from(b).slice(25..)));
                }
                other => bail!(PgError::new(format!("bad replication message {other}"))),
            }
        }
    }
}
fn copy_header(r: &mut Reader<'_>) -> Result<()> {
    ensure!(
        r.take(11)? == b"PGCOPY\n\xff\r\n\0" && r.int()? >> 16 == 0,
        PgError::new("invalid COPY header")
    );
    r.bytes()?;
    Ok(())
}
fn copy_row(rel: &Relation, r: &mut Reader<'_>) -> Result<Option<PgTuple>> {
    let n = r.short()?;
    if n == u16::MAX {
        return Ok(None);
    }
    ensure!(
        n as usize == rel.columns.len(),
        PgError::new("COPY schema mismatch")
    );
    let mut row = Vec::with_capacity(n as usize);
    for c in &rel.columns {
        let size = r.int()?;
        row.push(if size == u32::MAX {
            PgValue::Null
        } else {
            c.value(&Datum::Binary(r.take(size as usize)?.into()))?
        });
    }
    Ok(Some(row))
}
pub fn copy_binary(rel: &Relation, data: &[u8]) -> Result<Vec<PgTuple>> {
    let mut r = Reader(data);
    copy_header(&mut r)?;
    let mut rows = vec![];
    while let Some(row) = copy_row(rel, &mut r)? {
        rows.push(row)
    }
    ensure!(r.0.is_empty(), PgError::new("COPY trailing data"));
    Ok(rows)
}

/// Execute `COPY (<select_sql>) TO STDOUT (FORMAT binary)` and stream every decoded row
/// directly to `on_row(row, row_wire_bytes)` through the canonical [`CopyBinaryStreamDecoder`]
/// without buffering the entire wire stream or decoded result set in memory.
///
/// Returning `Ok(false)` from `on_row` stops decoding and drains remaining wire frames
/// without allocating or retaining rows so the SQL connection stays synchronized.
pub async fn copy_query_binary_stream<F>(
    client: &tokio_postgres::Client,
    rel: &Relation,
    select_sql: &str,
    wire_limit: usize,
    max_bytes: usize,
    mut on_row: F,
) -> Result<()>
where
    F: FnMut(PgTuple, usize) -> Result<bool>,
{
    let trimmed = select_sql.trim().trim_end_matches(';');
    let copy_sql = format!("COPY ({trimmed}) TO STDOUT (FORMAT binary)");
    let stream = client.copy_out(&copy_sql).await.map_err(|e| {
        raise_tokio_postgres(e, "failed to start binary COPY for backfill chunk query")
    })?;
    pin_mut!(stream);
    let mut decoder = CopyBinaryStreamDecoder::new(rel, wire_limit, MAX_BOOTSTRAP_ROW_BYTES);
    let mut wire_bytes = 0usize;
    let mut stopped = false;
    while let Some(chunk) = stream.try_next().await.map_err(|e| {
        raise_tokio_postgres(e, "failed reading binary COPY stream for backfill chunk")
    })? {
        if stopped {
            continue;
        }
        wire_bytes = wire_bytes.saturating_add(chunk.len());
        ensure!(
            wire_bytes <= max_bytes,
            PgError::new(format!(
                "backfill binary COPY chunk exceeded {max_bytes} byte cap"
            ))
        );
        if !decoder.push_chunk(&chunk, &mut on_row)? {
            stopped = true;
        }
    }
    if !stopped {
        decoder.finish()?;
    }
    Ok(())
}

/// Execute `COPY (<select_sql>) TO STDOUT (FORMAT binary)` and collect all rows through
/// [`copy_query_binary_stream`], enforcing `max_bytes` on the wire stream.
pub async fn copy_query_binary(
    client: &tokio_postgres::Client,
    rel: &Relation,
    select_sql: &str,
    max_bytes: usize,
) -> Result<Vec<PgTuple>> {
    let mut rows = Vec::new();
    copy_query_binary_stream(
        client,
        rel,
        select_sql,
        DEFAULT_MAX_WIRE_FRAME_BYTES as usize,
        max_bytes,
        |row, _| {
            rows.push(row);
            Ok(true)
        },
    )
    .await?;
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streaming_copy_binary_exceeds_128_mib_within_bounded_chunk_budget() -> Result<()> {
        let rel = Relation {
            id: 1,
            namespace: "public".into(),
            name: "wide".into(),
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
                    oid: 17,
                    typmod: -1,
                    key: false,
                    attnum: 2,
                    initial_default: None,
                },
            ],
            attnum_field_ids: std::collections::BTreeMap::new(),
            relfilenode: None,
            pk_attnums: Vec::new(),
        };
        // Build a synthetic binary COPY stream totaling >136 MiB of decoded payload
        // (past the old 128 MiB full-table COPY cap), delivered in 64 KiB row chunks.
        let mut header = Vec::new();
        header.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
        header.extend_from_slice(&0u32.to_be_bytes());
        header.extend_from_slice(&0u32.to_be_bytes());

        let payload_len = 64 * 1024usize;
        let payload = vec![b'a'; payload_len];
        let mut row_frame = Vec::with_capacity(2 + 4 + 4 + 4 + payload_len);
        row_frame.extend_from_slice(&2i16.to_be_bytes());
        row_frame.extend_from_slice(&4i32.to_be_bytes());
        row_frame.extend_from_slice(&1i32.to_be_bytes());
        row_frame.extend_from_slice(&(payload_len as i32).to_be_bytes());
        row_frame.extend_from_slice(&payload);

        let trailer = (-1i16).to_be_bytes();
        let row_count = 2_200usize; // 2,200 * 64 KiB = 137.5 MiB > 128 MiB
        let frames = std::iter::once(header.as_slice())
            .chain(std::iter::repeat_n(row_frame.as_slice(), row_count))
            .chain(std::iter::once(trailer.as_slice()));

        let mut total_rows = 0usize;
        let mut total_bytes = 0usize;
        let mut chunks_seen = 0usize;
        let mut max_chunk_rows = 0usize;
        decode_copy_binary_chunks(
            &rel,
            DEFAULT_MAX_WIRE_FRAME_BYTES as usize,
            4 << 20,
            1024,
            frames,
            |batch, _is_final| {
                if !batch.is_empty() {
                    chunks_seen += 1;
                    max_chunk_rows = max_chunk_rows.max(batch.len());
                    total_rows += batch.len();
                    for row in &batch {
                        if let PgValue::Bytes(b) = &row[1] {
                            total_bytes += b.len();
                        }
                    }
                }
                Ok(())
            },
        )?;
        assert_eq!(total_rows, row_count);
        assert!(total_bytes > 128 << 20);
        assert!(
            chunks_seen >= 30 && max_chunk_rows <= 64,
            "expected bounded streaming chunks, got chunks={chunks_seen} max_chunk_rows={max_chunk_rows}"
        );
        Ok(())
    }

    #[test]
    fn copy_binary_stream_decoder_handles_arbitrary_splits_early_stop_and_caps() -> Result<()> {
        let rel = Relation {
            id: 1,
            namespace: "public".into(),
            name: "split_test".into(),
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
            attnum_field_ids: std::collections::BTreeMap::new(),
            relfilenode: None,
            pk_attnums: Vec::new(),
        };
        let mut wire = Vec::new();
        wire.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
        wire.extend_from_slice(&0u32.to_be_bytes());
        wire.extend_from_slice(&0u32.to_be_bytes());
        for i in 0..25i32 {
            let text = format!("row-payload-{i:04}");
            wire.extend_from_slice(&2i16.to_be_bytes());
            wire.extend_from_slice(&4i32.to_be_bytes());
            wire.extend_from_slice(&i.to_be_bytes());
            wire.extend_from_slice(&(text.len() as i32).to_be_bytes());
            wire.extend_from_slice(text.as_bytes());
        }
        wire.extend_from_slice(&(-1i16).to_be_bytes());

        let expected = copy_binary(&rel, &wire)?;
        // Feed through pathological tiny chunk sizes (1, 3, 7, 13 bytes) splitting header,
        // field lengths, values, and trailer arbitrarily.
        for chunk_sz in [1usize, 3, 7, 13, 64] {
            let mut dec =
                CopyBinaryStreamDecoder::new(&rel, DEFAULT_MAX_WIRE_FRAME_BYTES as usize, 4096);
            let mut got = Vec::new();
            for piece in wire.chunks(chunk_sz) {
                assert!(dec.push_chunk(piece, |row, _| {
                    got.push(row);
                    Ok(true)
                })?);
            }
            dec.finish()?;
            assert_eq!(got, expected, "mismatch for chunk_sz={chunk_sz}");
        }

        // Early stop after 5 rows must stop decoding without buffering the rest of the stream.
        let mut dec =
            CopyBinaryStreamDecoder::new(&rel, DEFAULT_MAX_WIRE_FRAME_BYTES as usize, 4096);
        let mut got = Vec::new();
        for piece in wire.chunks(11) {
            let keep = dec.push_chunk(piece, |row, _| {
                got.push(row);
                Ok(got.len() < 5)
            })?;
            if !keep {
                break;
            }
        }
        assert_eq!(got.len(), 5);
        assert_eq!(got, expected[..5]);

        // Oversize single row must fail closed before accumulating past `max_row_bytes`.
        let mut tight =
            CopyBinaryStreamDecoder::new(&rel, DEFAULT_MAX_WIRE_FRAME_BYTES as usize, 20);
        assert!(tight.push_chunk(&wire, |_, _| Ok(true)).is_err());

        // Truncated stream (missing trailer) fails in `finish()`.
        let mut trunc =
            CopyBinaryStreamDecoder::new(&rel, DEFAULT_MAX_WIRE_FRAME_BYTES as usize, 4096);
        trunc.push_chunk(&wire[..wire.len() - 2], |_, _| Ok(true))?;
        assert!(trunc.finish().is_err());
        Ok(())
    }

    #[test]
    fn wire_error_response_extracts_typed_sqlstate() {
        let admin_shutdown =
            b"SFATAL\0C57P01\0Mterminating connection due to administrator command\0\0";
        let err = PgError::from_wire_error_response(admin_shutdown);
        assert_eq!(err.sqlstate(), Some("57P01"));
        assert!(err.is_transient_disconnect());

        let crash_shutdown = b"SFATAL\0C57P02\0Mthe database system is in recovery mode\0\0";
        let err = PgError::from_wire_error_response(crash_shutdown);
        assert_eq!(err.sqlstate(), Some("57P02"));
        assert!(err.is_transient_disconnect());

        let perm_denied = b"SERROR\0C42501\0Mpermission denied for table items\0\0";
        let err = PgError::from_wire_error_response(perm_denied);
        assert_eq!(err.sqlstate(), Some("42501"));
        assert!(!err.is_transient_disconnect());

        let auth_failed =
            b"SFATAL\0C28P01\0Mpassword authentication failed for user \"postberg\"\0\0";
        let err = PgError::from_wire_error_response(auth_failed);
        assert_eq!(err.sqlstate(), Some("28P01"));
        assert!(!err.is_transient_disconnect());
    }

    #[test]
    fn table_names_require_one_valid_selection() -> Result<()> {
        let mut source = Source {
            sslmode: None,
            sslrootcert: None,
            host: "localhost".into(),
            port: 5432,
            user: "postgres".into(),
            database: "postgres".into(),
            slot: "slot".into(),
            publication: "pub".into(),
            namespace: "public".into(),
            table: Some("items".into()),
            tables: None,
        };
        assert_eq!(source.table_names()?, ["items"]);
        source.tables = Some(vec!["orders".into(), "item_2".into()]);
        assert!(source.table_names().is_err());
        source.table = None;
        assert_eq!(source.table_names()?, ["orders", "item_2"]);
        for invalid in [
            vec![],
            vec!["items", "items"],
            vec!["items", "Bad"],
            vec![""],
            vec!["a.b"],
        ] {
            source.tables = Some(invalid.into_iter().map(String::from).collect());
            assert!(source.table_names().is_err());
        }
        source.tables = None;
        assert!(source.table_names().is_err());
        source.table = Some("a".repeat(64));
        assert!(source.table_names().is_err());
        Ok(())
    }

    #[test]
    fn reject_oversize_header_before_body() -> Result<()> {
        tokio::runtime::Runtime::new()
            .or_raise(|| PgError::new("runtime init"))?
            .block_on(async {
                let (socket, mut server) = tokio::io::duplex(8);
                let (read, _) = tokio::io::split(Box::new(socket) as Box<dyn tls::Socket>);
                let mut reader = PayloadReader::new(read, MIN_WIRE_FRAME_BYTES)?;
                server
                    .write_all(b"d\x40\0\0\0")
                    .await
                    .or_raise(|| PgError::new("write header"))?;
                let error = tokio::time::timeout(std::time::Duration::from_secs(1), reader.recv())
                    .await
                    .or_raise(|| PgError::new("recv timeout"))?
                    .unwrap_err();
                assert!(error.to_string().contains("max_wire_frame_bytes"));
                Ok(())
            })
    }
    #[test]
    fn idle_feedback_preserves_partial_frame() -> Result<()> {
        tokio::runtime::Runtime::new()
            .or_raise(|| PgError::new("runtime init"))?
            .block_on(async {
                let (socket, mut server) = tokio::io::duplex(128);
                let socket: Box<dyn tls::Socket> = Box::new(socket);
                let (read, write) = tokio::io::split(socket);
                let mut reader = PayloadReader::new(read, DEFAULT_MAX_WIRE_FRAME_BYTES)?;
                let mut feedback = Feedback::new(write);
                server
                    .write_all(b"d\0\0\0\x1ew")
                    .await
                    .or_raise(|| PgError::new("write partial"))?;
                let mut next = std::pin::pin!(reader.next_payload());
                assert!(
                    tokio::time::timeout(std::time::Duration::from_millis(1), &mut next)
                        .await
                        .is_err()
                );
                feedback.acknowledge(42).await?;
                let mut ack = [0; 39];
                server
                    .read_exact(&mut ack)
                    .await
                    .or_raise(|| PgError::new("read ack"))?;
                assert_eq!(&ack[..6], b"d\0\0\0\x26r");
                for pos in [6, 14, 22] {
                    assert_eq!(&ack[pos..pos + 8], &42u64.to_be_bytes());
                }
                server
                    .write_all(&[0; 24])
                    .await
                    .or_raise(|| PgError::new("write envelope"))?;
                server
                    .write_all(b"E")
                    .await
                    .or_raise(|| PgError::new("write payload"))?;
                assert_eq!(next.await?.unwrap().as_ref(), b"E");
                Ok(())
            })
    }

    #[test]
    fn io_errors_preserved_in_exn_frame_tree() -> Result<()> {
        tokio::runtime::Runtime::new()
            .or_raise(|| PgError::new("runtime init"))?
            .block_on(async {
                let (socket, server) = tokio::io::duplex(8);
                drop(server);
                let mut reader = PayloadReader::new(socket, MIN_WIRE_FRAME_BYTES)?;
                let err = reader.recv().await.unwrap_err();
                assert!(
                    err.frame()
                        .children()
                        .iter()
                        .any(|child| child.error().is::<std::io::Error>()),
                    "expected underlying std::io::Error frame, got: {err:?}"
                );
                Ok(())
            })
    }
}

#[test]
fn slot_must_retain_required_wal() -> Result<()> {
    let mut slot = SlotObservation {
        confirmed: 10,
        restart: Some(9),
        wal_status: Some("reserved".into()),
        invalidation_reason: None,
        safe_wal_size: None,
    };
    assert_eq!(slot.validate()?, 10);
    slot.wal_status = Some("extended".into());
    slot.safe_wal_size = Some(1);
    assert_eq!(slot.validate()?, 10);
    for bad in [
        SlotObservation {
            restart: None,
            ..slot.clone()
        },
        SlotObservation {
            restart: Some(11),
            ..slot.clone()
        },
        SlotObservation {
            wal_status: None,
            ..slot.clone()
        },
        SlotObservation {
            wal_status: Some("lost".into()),
            ..slot.clone()
        },
        SlotObservation {
            wal_status: Some("unreserved".into()),
            ..slot.clone()
        },
        SlotObservation {
            invalidation_reason: Some("wal_removed".into()),
            ..slot.clone()
        },
        SlotObservation {
            safe_wal_size: Some(0),
            ..slot.clone()
        },
        SlotObservation {
            safe_wal_size: Some(-1),
            ..slot
        },
    ] {
        assert!(bad.validate().is_err());
    }
    Ok(())
}
