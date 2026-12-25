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

//! Unpartitioned Iceberg manifests. Each bounded shard is one Avro OCF
//! block. Field order here is also the binary record order.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;

use exn::OptionExt;
use exn::ResultExt;
use exn::ensure;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::manifest::ManifestFile;
use goose_iceberg_spec::manifest::decode_list;
use goose_iceberg_spec::manifest::decode_manifest_one;
use serde_json::Value;
use serde_json::json;
use sha2::Digest;
use uuid::Uuid;

use crate::DataFile;
use crate::DeleteFile;
use crate::IcebergError;
use crate::Result;
use crate::State;
use crate::Store;

const SHARD_FILE_LIMIT: u64 = 1024;
const SHARD_BYTE_LIMIT: usize = 1 << 20;
const TAIL_MANIFEST_LIMIT: usize = 8;
const MAX_CACHED_LISTS: usize = 64;
const MAX_CACHED_SHARDS: usize = 512;
const MAX_CACHED_SHARD_BYTES: usize = 16 << 20;

fn is_clean_live_header(h: &ManifestFile) -> bool {
    h.deleted_files_count == 0
        && h.deleted_rows_count == 0
        && h.partition_spec_id == 0
        && h.manifest_length > 0
        && h.manifest_length <= 16 << 20
        && (h.existing_files_count > 0 || h.added_files_count > 0)
}

fn is_mature_header(h: &ManifestFile) -> bool {
    is_clean_live_header(h)
        && (u64::from(h.existing_files_count).saturating_add(u64::from(h.added_files_count))
            >= SHARD_FILE_LIMIT
            || h.manifest_length >= SHARD_BYTE_LIMIT as u64)
}

fn write_manifest_header(list: &mut Avro, h: &ManifestFile, v3: bool) {
    list.string(&h.manifest_path);
    for x in [
        h.manifest_length,
        h.partition_spec_id as u64,
        h.content,
        h.sequence_number,
        h.min_sequence_number,
        h.added_snapshot_id as u64,
        u64::from(h.added_files_count),
        u64::from(h.existing_files_count),
        u64::from(h.deleted_files_count),
        h.added_rows_count,
        h.existing_rows_count,
        h.deleted_rows_count,
    ] {
        list.long(x);
    }
    if v3 {
        list.optional(h.first_row_id);
    }
}

#[derive(Clone, PartialEq, Eq)]
struct CachedEntry {
    path: String,
    offset: usize,
    length: usize,
    size: u64,
    count: u64,
    snapshot: u64,
    sequence: u64,
    file_sequence_number: u64,
    first_row: Option<u64>,
    referenced_data_file: Option<String>,
    puffin: bool,
}

impl CachedEntry {
    fn from_live(f: &DataFile, delete: Option<&DeleteFile>, file_seq: u64) -> Self {
        let puffin = delete.is_some_and(|d| d.length != 0);
        let (path, size, count, snapshot, sequence) = match delete {
            None => (&f.path, f.size, f.count, f.snapshot, f.sequence),
            Some(d) => (&d.path, d.size, d.count, d.snapshot, d.sequence),
        };
        Self {
            path: path.clone(),
            offset: delete.filter(|_| puffin).map_or(0, |d| d.offset),
            length: delete.filter(|_| puffin).map_or(0, |d| d.length),
            size,
            count,
            snapshot,
            sequence,
            file_sequence_number: file_seq,
            first_row: delete.is_none().then_some(f.first_row).flatten(),
            referenced_data_file: puffin.then(|| f.path.clone()),
            puffin,
        }
    }

    fn matches_live(&self, f: &DataFile, delete: Option<&DeleteFile>) -> bool {
        delete
            .map_or(f.file_sequence_number, |d| d.file_sequence_number)
            .is_some_and(|seq| *self == Self::from_live(f, delete, seq))
    }

    fn approx_bytes(&self) -> usize {
        size_of::<Self>()
            + self.path.len()
            + self.referenced_data_file.as_ref().map_or(0, String::len)
    }
}

struct CachedShard {
    v3: bool,
    writer_schema_id: i32,
    content: u64,
    entries: Vec<CachedEntry>,
    approx_bytes: usize,
}

type ListKey = (String, String, String);
type ShardKey = (String, String, u64, i64, u64, Option<u64>);

fn shard_key(table_uuid: &str, h: &ManifestFile) -> ShardKey {
    (
        table_uuid.to_owned(),
        h.manifest_path.clone(),
        h.manifest_length,
        h.added_snapshot_id,
        h.sequence_number,
        h.first_row_id,
    )
}

struct BoundedMap<K, V> {
    map: BTreeMap<K, (V, usize)>,
    order: VecDeque<K>,
    bytes: usize,
}

impl<K, V> Default for BoundedMap<K, V> {
    fn default() -> Self {
        Self {
            map: BTreeMap::new(),
            order: VecDeque::new(),
            bytes: 0,
        }
    }
}

impl<K: Ord + Clone, V> BoundedMap<K, V> {
    fn get(&self, k: &K) -> Option<&V> {
        self.map.get(k).map(|(v, _)| v)
    }

    fn insert(&mut self, key: K, val: V, weight: usize, max_entries: usize, max_bytes: usize) {
        if weight > max_bytes {
            return;
        }
        if let Some((_, prev)) = self.map.remove(&key) {
            self.bytes = self.bytes.saturating_sub(prev);
            self.order.retain(|k| k != &key);
        }
        while self.map.len() >= max_entries || self.bytes.saturating_add(weight) > max_bytes {
            let Some(old) = self.order.pop_front() else {
                break;
            };
            if let Some((_, w)) = self.map.remove(&old) {
                self.bytes = self.bytes.saturating_sub(w);
            }
        }
        self.bytes = self.bytes.saturating_add(weight);
        self.map.insert(key.clone(), (val, weight));
        self.order.push_back(key);
    }
}

#[derive(Default)]
struct RetentionCache {
    lists: BoundedMap<ListKey, Vec<ManifestFile>>,
    shards: BoundedMap<ShardKey, Arc<CachedShard>>,
}

fn retention_cache() -> &'static Mutex<RetentionCache> {
    static CACHE: OnceLock<Mutex<RetentionCache>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(RetentionCache::default()))
}

struct RetentionCtx<'a> {
    store: &'a dyn Store,
    meta: Option<&'a Value>,
    table_uuid: &'a str,
    known_schemas: BTreeSet<i32>,
    parent_id: i64,
    parsed_table: std::cell::OnceCell<Option<TableMetadata>>,
}

impl<'a> RetentionCtx<'a> {
    fn table(&self) -> Option<&TableMetadata> {
        self.parsed_table
            .get_or_init(|| {
                let bytes = serde_json::to_vec(self.meta?).ok()?;
                TableMetadata::parse(&bytes).ok()
            })
            .as_ref()
    }

    fn load_parent_headers(&self, parent_snap: &Value) -> Option<Vec<ManifestFile>> {
        let list_path = parent_snap["manifest-list"].as_str()?;
        let expected_digest = parent_snap["summary"]["postberg.manifest-list-sha256"].as_str();
        if let Some(digest) = expected_digest
            && !self.table_uuid.is_empty()
            && let Some(cached) = retention_cache()
                .lock()
                .unwrap()
                .lists
                .get(&(
                    self.table_uuid.to_owned(),
                    list_path.to_owned(),
                    digest.to_owned(),
                ))
                .cloned()
        {
            return Some(cached);
        }
        let snap = self.table()?.snapshots().get(&self.parent_id)?;
        let bytes = self.store.get_bounded(list_path, 16 << 20).ok()?;
        let actual_digest = hex::encode(sha2::Sha256::digest(&bytes));
        if expected_digest.is_some_and(|exp| exp != actual_digest) {
            return None;
        }
        let headers = decode_list(snap, &bytes).ok()?;
        if !self.table_uuid.is_empty() {
            retention_cache().lock().unwrap().lists.insert(
                (
                    self.table_uuid.to_owned(),
                    list_path.to_owned(),
                    actual_digest,
                ),
                headers.clone(),
                1,
                MAX_CACHED_LISTS,
                MAX_CACHED_LISTS,
            );
        }
        Some(headers)
    }

    fn load_shard(&self, h: &ManifestFile) -> Option<Arc<CachedShard>> {
        let key = (!self.table_uuid.is_empty()).then(|| shard_key(self.table_uuid, h));
        if let Some(key) = &key
            && let Some(cached) = retention_cache().lock().unwrap().shards.get(key).cloned()
        {
            return Some(cached);
        }
        let table = self.table()?;
        let snap = table.snapshots().get(&self.parent_id)?;
        let length = usize::try_from(h.manifest_length).ok()?;
        let bytes = self.store.get_bounded(&h.manifest_path, length).ok()?;
        let v3 = match apache_avro::Reader::new(&bytes[..])
            .ok()?
            .user_metadata()
            .get("format-version")
            .and_then(|v| std::str::from_utf8(v).ok())
        {
            Some("3") => true,
            Some("2") => false,
            _ => return None,
        };
        let decoded = decode_manifest_one(table, snap, h, &bytes).ok()?;
        let (mut entries, mut approx_bytes) = (
            Vec::with_capacity(decoded.entries.len()),
            size_of::<CachedShard>(),
        );
        for e in decoded.entries {
            if !e.partition.is_empty() || e.content > 1 || e.file_format.is_some() {
                return None;
            }
            let puffin = e.offset.is_some();
            let entry = CachedEntry {
                path: e.path,
                offset: usize::try_from(e.offset.unwrap_or(0)).ok()?,
                length: usize::try_from(e.length.unwrap_or(0)).ok()?,
                size: e.size,
                count: e.count,
                snapshot: u64::try_from(e.snapshot).ok()?,
                sequence: e.sequence,
                file_sequence_number: e.file_sequence,
                first_row: e.first_row,
                referenced_data_file: e.reference,
                puffin,
            };
            approx_bytes = approx_bytes.saturating_add(entry.approx_bytes());
            entries.push(entry);
        }
        let shard = Arc::new(CachedShard {
            v3,
            writer_schema_id: decoded.writer_schema_id,
            content: h.content,
            entries,
            approx_bytes,
        });
        if let Some(key) = key {
            retention_cache().lock().unwrap().shards.insert(
                key,
                shard.clone(),
                shard.approx_bytes,
                MAX_CACHED_SHARDS,
                MAX_CACHED_SHARD_BYTES,
            );
        }
        Some(shard)
    }

    fn select_retained<'h>(
        &self,
        parent_headers: &'h [ManifestFile],
        s: &State,
        deletes: bool,
        extra_deletes: &[DataFile],
    ) -> Vec<(&'h ManifestFile, Arc<CachedShard>)> {
        let (v3, kind) = (s.version == 3, u64::from(deletes));
        let mut live_data: BTreeMap<&str, (u32, &DataFile)> = BTreeMap::new();
        let mut live_deletes: BTreeMap<(&str, usize), (&DataFile, &DeleteFile)> = BTreeMap::new();
        if deletes {
            for f in s.files.values().chain(extra_deletes.iter()) {
                if let Some(d) = &f.delete {
                    live_deletes
                        .entry((d.path.as_str(), d.offset))
                        .or_insert((f, d));
                }
            }
        } else {
            for (&id, f) in &s.files {
                live_data.insert(f.path.as_str(), (id, f));
            }
        }
        let mut claimed: BTreeSet<(String, usize)> = BTreeSet::new();
        let mut intact = Vec::new();
        for h in parent_headers {
            if h.content != kind
                || !is_clean_live_header(h)
                || !crate::owned_path(self.store.root(), &h.manifest_path)
                || h.sequence_number >= s.sequence
                || h.min_sequence_number > h.sequence_number
                || h.added_snapshot_id <= 0
                || h.added_snapshot_id as u64 == s.id
                || if v3 && !deletes {
                    !h.first_row_id
                        .is_some_and(|fr| s.first_row.is_some_and(|start| fr <= start))
                } else {
                    h.first_row_id.is_some()
                }
            {
                continue;
            }
            let Some(shard) = self.load_shard(h) else {
                continue;
            };
            if shard.v3 != v3
                || shard.content != kind
                || shard.entries.is_empty()
                || !self.known_schemas.contains(&shard.writer_schema_id)
            {
                continue;
            }
            let mut local = BTreeSet::new();
            let all_match = shard.entries.iter().all(|e| {
                let k = (e.path.clone(), e.offset);
                if claimed.contains(&k) || !local.insert(k) {
                    return false;
                }
                if deletes {
                    live_deletes
                        .get(&(e.path.as_str(), e.offset))
                        .is_some_and(|&(f, d)| d.snapshot != s.id && e.matches_live(f, Some(d)))
                } else {
                    live_data.get(e.path.as_str()).is_some_and(|&(id, f)| {
                        !s.inherited.contains(&id)
                            && f.snapshot != s.id
                            && e.matches_live(f, None)
                            && (!v3
                                || e.first_row
                                    .and_then(|fr| fr.checked_add(e.count))
                                    .is_some_and(|end| {
                                        s.first_row.is_some_and(|start| end <= start)
                                    }))
                    })
                }
            });
            if all_match {
                claimed.extend(local);
                intact.push((h, shard, is_mature_header(h)));
            }
        }
        let has_actual_removed = if deletes {
            s.removed
                .iter()
                .filter_map(|f| f.delete.as_ref())
                .any(|d| !live_deletes.contains_key(&(d.path.as_str(), d.offset)))
        } else {
            s.removed
                .iter()
                .any(|f| !live_data.contains_key(f.path.as_str()))
        };
        let mut unclaimed_added = 0usize;
        let mut has_unclaimed_non_added = false;
        if deletes {
            for (&(path, offset), &(_, d)) in &live_deletes {
                if !claimed.contains(&(path.to_owned(), offset)) {
                    if d.snapshot == s.id {
                        unclaimed_added += 1;
                    } else {
                        has_unclaimed_non_added = true;
                    }
                }
            }
        } else {
            for (&path, &(_id, f)) in &live_data {
                if !claimed.contains(&(path.to_owned(), 0)) {
                    if f.snapshot == s.id {
                        unclaimed_added += 1;
                    } else {
                        has_unclaimed_non_added = true;
                    }
                }
            }
        }
        let small_tail = intact.iter().filter(|(_, _, mature)| !*mature).count();
        let retain_small_tail = !has_actual_removed
            && !has_unclaimed_non_added
            && (unclaimed_added == 0 || small_tail < TAIL_MANIFEST_LIMIT);
        intact
            .into_iter()
            .filter(|(_, _, mature)| retain_small_tail || *mature)
            .map(|(h, shard, _)| (h, shard))
            .collect()
    }
}

#[derive(Default)]
struct Avro(Vec<u8>);
impl Avro {
    fn long(&mut self, n: u64) {
        let mut x = (n << 1) ^ (0u64.wrapping_sub(n >> 63));
        while x >= 128 {
            self.0.push(x as u8 | 128);
            x >>= 7
        }
        self.0.push(x as u8);
    }
    fn string(&mut self, s: &str) {
        self.long(s.len() as u64);
        self.0.extend(s.as_bytes());
    }
    fn optional(&mut self, n: Option<u64>) {
        self.long(n.is_some() as u64);
        if let Some(n) = n {
            self.long(n)
        }
    }
    fn file(self, schema: Value, metadata: &[(&str, String)], count: u64) -> Vec<u8> {
        let mut f = Self(b"Obj\x01".to_vec());
        f.long(1 + metadata.len() as u64);
        f.string("avro.schema");
        f.string(&schema.to_string());
        for (key, value) in metadata {
            f.string(key);
            f.string(value)
        }
        f.long(0);
        let marker = Uuid::new_v4().into_bytes();
        f.0.extend(marker);
        if count > 0 {
            f.long(count);
            f.long(self.0.len() as u64);
            f.0.extend(self.0);
            f.0.extend(marker)
        }
        f.0
    }
}
fn field(id: u32, name: &str, ty: &str) -> Value {
    json!({"field-id":id,"name":name,"type":ty})
}
fn opt(id: u32, name: &str, ty: &str) -> Value {
    json!({"field-id":id,"name":name,"type":["null",ty],"default":null})
}
fn record(name: &str, fields: Vec<Value>) -> Value {
    json!({"type":"record","name":name,"fields":fields})
}
fn entry_schema(v3: bool) -> Value {
    let mut fields = vec![
        field(134, "content", "int"),
        field(100, "file_path", "string"),
        field(101, "file_format", "string"),
        json!({"field-id":102,"name":"partition","type":record("r102",vec![])}),
        field(103, "record_count", "long"),
        field(104, "file_size_in_bytes", "long"),
    ];
    if v3 {
        fields.extend([
            opt(142, "first_row_id", "long"),
            opt(143, "referenced_data_file", "string"),
            opt(144, "content_offset", "long"),
            opt(145, "content_size_in_bytes", "long"),
        ])
    }
    record(
        "manifest_entry",
        vec![
            field(0, "status", "int"),
            opt(1, "snapshot_id", "long"),
            opt(3, "sequence_number", "long"),
            opt(4, "file_sequence_number", "long"),
            json!({"field-id":2,"name":"data_file","type":record("r2",fields)}),
        ],
    )
}
fn list_schema(v3: bool) -> Value {
    let mut fields = vec![
        field(500, "manifest_path", "string"),
        field(501, "manifest_length", "long"),
        field(502, "partition_spec_id", "int"),
        field(517, "content", "int"),
        field(515, "sequence_number", "long"),
        field(516, "min_sequence_number", "long"),
        field(503, "added_snapshot_id", "long"),
        field(504, "added_files_count", "int"),
        field(505, "existing_files_count", "int"),
        field(506, "deleted_files_count", "int"),
        field(512, "added_rows_count", "long"),
        field(513, "existing_rows_count", "long"),
        field(514, "deleted_rows_count", "long"),
    ];
    if v3 {
        fields.push(opt(520, "first_row_id", "long"))
    }
    record("manifest_file", fields)
}
#[cfg(test)]
pub fn write(store: &dyn Store, s: &State, parent: u64) -> Result<(String, Vec<String>, String)> {
    write_with_parent(store, None, None, s, parent)
}

pub fn write_with_parent(
    store: &dyn Store,
    meta: Option<&Value>,
    parent_snap: Option<&Value>,
    s: &State,
    parent: u64,
) -> Result<(String, Vec<String>, String)> {
    let base = format!(
        "{}/metadata/{}",
        store.root(),
        s.staging_id
            .as_ref()
            .map(|id| format!("postberg/{id}"))
            .unwrap_or_else(|| Uuid::new_v4().to_string())
    );
    let v3 = s.version == 3;
    let ctx = RetentionCtx {
        store,
        meta,
        table_uuid: meta
            .and_then(|m| m["table-uuid"].as_str())
            .unwrap_or_default(),
        known_schemas: meta
            .and_then(|m| m["schemas"].as_array())
            .into_iter()
            .flatten()
            .filter_map(|sc| i32::try_from(sc["schema-id"].as_i64()?).ok())
            .collect(),
        parent_id: i64::try_from(parent).unwrap_or(0),
        parsed_table: std::cell::OnceCell::new(),
    };
    let parent_headers = parent_snap
        .filter(|_| parent != 0 && !ctx.known_schemas.is_empty())
        .and_then(|snap| ctx.load_parent_headers(snap))
        .unwrap_or_default();
    let writer_schema_id = i32::try_from(s.schema["schema-id"].as_i64().unwrap_or(0)).unwrap_or(0);

    let mut list = Avro::default();
    let mut objects = vec![];
    let mut paths = vec![];
    let mut count = 0;
    let mut written_headers = Vec::new();
    let mut pending_shards = Vec::new();
    for deletes in [false, true] {
        let mut seen: BTreeSet<(&str, usize)> = BTreeSet::new();
        let mut next_row = if v3 {
            s.first_row
                .ok_or_raise(|| IcebergError::new("missing v3 allocation"))?
        } else {
            0
        };
        let mut shard = 0;
        // The file ID allocator is monotonic. Emitting in ascending order is
        // essential for readers inheriting row IDs from the manifest list.
        let mut extra = Vec::new();
        if deletes {
            for file in s.files.values() {
                for d in s.additional_positions.get(&file.path).into_iter().flatten() {
                    let mut f = file.clone();
                    f.delete = Some(d.clone());
                    extra.push(f);
                }
            }
        }
        let retained = ctx.select_retained(&parent_headers, s, deletes, &extra);
        for (header, cached) in &retained {
            write_manifest_header(&mut list, header, v3);
            written_headers.push((*header).clone());
            count += 1;
            ensure!(
                list.0.len() <= 8 << 20,
                IcebergError::new("manifest list capacity exceeded")
            );
            for e in &cached.entries {
                seen.insert((e.path.as_str(), e.offset));
            }
        }
        let mut inputs = s
            .files
            .iter()
            .map(|(id, f)| (f, false, s.inherited.contains(id)))
            .chain(extra.iter().map(|f| (f, false, false)))
            .chain(s.removed.iter().map(|f| (f, true, false)))
            .peekable();
        while inputs.peek().is_some() {
            let mut body = Avro::default();
            let mut files = [0u64; 3];
            let mut rows = [0u64; 3];
            let mut min_seq = s.sequence;
            let allocation = next_row;
            let mut shard_entries = Vec::new();
            let mut shard_approx_bytes = size_of::<CachedShard>();
            for (f, removed, inherit) in inputs.by_ref() {
                let delete = if deletes {
                    let Some(d) = &f.delete else { continue };
                    if !seen.insert((d.path.as_str(), d.offset)) {
                        continue;
                    }
                    Some(d)
                } else {
                    if !seen.insert((f.path.as_str(), 0)) {
                        continue;
                    }
                    None
                };
                let (path, size, n, snapshot, seq, file_seq) = match delete {
                    None => (
                        &f.path,
                        f.size,
                        f.count,
                        f.snapshot,
                        f.sequence,
                        f.file_sequence_number,
                    ),
                    Some(d) => (
                        &d.path,
                        d.size,
                        d.count,
                        d.snapshot,
                        d.sequence,
                        d.file_sequence_number,
                    ),
                };
                let status = if removed {
                    2
                } else {
                    usize::from(snapshot == s.id)
                };
                if v3 && !deletes && (status == 1 || inherit) {
                    ensure!(
                        f.first_row == Some(next_row),
                        IcebergError::new("data file lineage out of allocation order")
                    );
                    next_row = next_row
                        .checked_add(n)
                        .ok_or_raise(|| IcebergError::new("row ID overflow"))?;
                }
                files[status] += 1;
                rows[status] += n;
                if !removed {
                    min_seq = min_seq.min(seq);
                }
                let file_seq =
                    file_seq.ok_or_raise(|| IcebergError::new("unknown physical file sequence"))?;
                body.long(status as u64);
                body.optional(Some(if removed { s.id } else { snapshot }));
                body.optional(Some(seq));
                body.optional(Some(file_seq));
                let puffin = delete.is_some_and(|d| d.length != 0);
                body.long(deletes as u64);
                body.string(path);
                body.string(if puffin { "PUFFIN" } else { "PARQUET" });
                body.long(n);
                body.long(size);
                if v3 {
                    body.optional(if !deletes && status != 1 && !inherit {
                        f.first_row
                    } else {
                        None
                    });
                    body.long(puffin as u64);
                    if puffin {
                        body.string(&f.path)
                    }
                    body.optional(delete.filter(|_| puffin).map(|d| d.offset as u64));
                    body.optional(delete.filter(|_| puffin).map(|d| d.length as u64));
                }
                if !removed && !ctx.table_uuid.is_empty() {
                    let entry = CachedEntry::from_live(f, delete, file_seq);
                    shard_approx_bytes = shard_approx_bytes.saturating_add(entry.approx_bytes());
                    shard_entries.push(entry);
                }
                ensure!(
                    body.0.len() <= 2 << 20,
                    IcebergError::new("oversized manifest record")
                );
                if body.0.len() >= SHARD_BYTE_LIMIT || files.iter().sum::<u64>() >= SHARD_FILE_LIMIT
                {
                    break;
                }
            }
            if files == [0, 0, 0] {
                continue;
            }
            let kind = if deletes { "deletes" } else { "data" };
            let data = body.file(
                entry_schema(v3),
                &[
                    ("schema", s.schema.to_string()),
                    ("schema-id", s.schema["schema-id"].to_string()),
                    ("partition-spec", "[]".into()),
                    ("partition-spec-id", "0".into()),
                    ("format-version", s.version.to_string()),
                    ("content", kind.into()),
                ],
                files.iter().sum(),
            );
            let path = if shard == 0 {
                format!("{base}-{kind}.avro")
            } else {
                format!("{base}-{kind}-{shard}.avro")
            };
            shard += 1;
            paths.push(path.clone());
            let header = ManifestFile {
                manifest_path: path.clone(),
                manifest_length: data.len() as u64,
                partition_spec_id: 0,
                content: u64::from(deletes),
                sequence_number: s.sequence,
                min_sequence_number: min_seq,
                added_snapshot_id: i64::try_from(s.id)
                    .or_raise(|| IcebergError::new("snapshot ID out of range"))?,
                added_files_count: u32::try_from(files[1])
                    .or_raise(|| IcebergError::new("manifest file count overflow"))?,
                existing_files_count: u32::try_from(files[0])
                    .or_raise(|| IcebergError::new("manifest file count overflow"))?,
                deleted_files_count: u32::try_from(files[2])
                    .or_raise(|| IcebergError::new("manifest file count overflow"))?,
                added_rows_count: rows[1],
                existing_rows_count: rows[0],
                deleted_rows_count: rows[2],
                first_row_id: (v3 && !deletes).then_some(allocation),
                partitions: None,
                key_metadata: None,
            };
            write_manifest_header(&mut list, &header, v3);
            ensure!(
                data.len() <= 16 << 20,
                IcebergError::new("oversized manifest shard")
            );
            if !ctx.table_uuid.is_empty() && is_clean_live_header(&header) {
                pending_shards.push((
                    shard_key(ctx.table_uuid, &header),
                    Arc::new(CachedShard {
                        v3,
                        writer_schema_id,
                        content: header.content,
                        entries: shard_entries,
                        approx_bytes: shard_approx_bytes,
                    }),
                ));
            }
            written_headers.push(header);
            if shard == 1 {
                objects.push((path, data));
            } else {
                store.put(&path, data)?;
            }
            count += 1;
            ensure!(
                list.0.len() <= 8 << 20,
                IcebergError::new("manifest list capacity exceeded")
            );
        }
        if v3 && !deletes {
            ensure!(
                s.next_row == next_row,
                IcebergError::new("incorrect added-rows")
            );
        }
    }
    let path = format!("{base}-list.avro");
    objects.push((
        path.clone(),
        list.file(
            list_schema(v3),
            &[
                ("snapshot-id", s.id.to_string()),
                (
                    "parent-snapshot-id",
                    if parent == 0 {
                        "null".into()
                    } else {
                        parent.to_string()
                    },
                ),
                ("sequence-number", s.sequence.to_string()),
                ("format-version", s.version.to_string()),
            ],
            count,
        ),
    ));
    let hash = hex::encode(sha2::Sha256::digest(&objects.last().unwrap().1));
    std::thread::scope(|scope| -> Result<()> {
        let writes: Vec<_> = objects
            .into_iter()
            .map(|(p, b)| scope.spawn(move || store.put(&p, b)))
            .collect();
        for write in writes {
            write
                .join()
                .map_err(|_| exn::Exn::new(IcebergError::new("manifest worker failed")))??;
        }
        Ok(())
    })?;
    if !ctx.table_uuid.is_empty() {
        let mut cache = retention_cache().lock().unwrap();
        for (key, shard) in pending_shards {
            let weight = shard.approx_bytes;
            cache.shards.insert(
                key,
                shard,
                weight,
                MAX_CACHED_SHARDS,
                MAX_CACHED_SHARD_BYTES,
            );
        }
        cache.lists.insert(
            (ctx.table_uuid.to_owned(), path.clone(), hash.clone()),
            written_headers,
            1,
            MAX_CACHED_LISTS,
            MAX_CACHED_LISTS,
        );
    }
    Ok((path, paths, hash))
}

#[test]
fn valid_shorter_container_cannot_hide_declared_entries() -> Result<()> {
    let store = crate::MemoryStore::default();
    let path = "memory://store/manifest";
    let list = "memory://store/list";
    let meta = json!({"format-version":2,"current-schema-id":0,"schemas":[{"schema-id":0}],"last-column-id":1});
    let snap = json!({"snapshot-id":1,"sequence-number":1,"manifest-list":list});
    let empty = Avro::default().file(entry_schema(false), &[], 0);
    for (files, rows, partial) in [(0, 0, false), (1, 0, false), (0, 1, false), (0, 0, true)] {
        let mut object = empty.clone();
        if partial {
            object.push(0x80);
        }
        let mut descriptor = Avro::default();
        descriptor.string(path);
        for value in [object.len() as u64, 0, 0, 1, 1, 1, files, 0, 0, rows, 0, 0] {
            descriptor.long(value);
        }
        store.put(path, object)?;
        store.put(list, descriptor.file(list_schema(false), &[], 1))?;
        let result = crate::raw::read_snapshot(&store, &meta, &snap);
        assert_eq!(result.is_ok(), files == 0 && rows == 0 && !partial);
    }
    Ok(())
}

#[test]
fn physical_applicability_at_equal_and_neighboring_sequences() -> Result<()> {
    use crate::MemoryStore;
    let store = MemoryStore::default();
    let target = "memory://store/data";
    let positions =
        crate::position_deletes(&[(target.to_string(), [0].into_iter().collect())].into())?;
    let size = positions.len() as u64;
    store.put("memory://store/positions", positions)?;
    let meta = json!({"format-version":2,"current-schema-id":0,"schemas":[{"schema-id":0}],"last-column-id":1});
    let snap = json!({"snapshot-id":9,"sequence-number":9,"manifest-list":"memory://store/list"});
    for content in [1, 2] {
        for seq in [4, 5, 6] {
            let mut list = Avro::default();
            for kind in [0, content] {
                let mut m = Avro::default();
                m.long(1);
                m.optional(Some(9));
                m.optional(Some(if kind == 0 { 5 } else { seq }));
                m.optional(Some(9));
                m.long(kind);
                m.string(if kind == 0 {
                    target
                } else {
                    "memory://store/positions"
                });
                m.string("PARQUET");
                m.long(1);
                m.long(size);
                let data = m.file(entry_schema(false), &[], 1);
                let path = format!("memory://store/m{kind}");
                list.string(&path);
                for v in [
                    data.len() as u64,
                    0,
                    u64::from(kind != 0),
                    9,
                    4,
                    9,
                    1,
                    0,
                    0,
                    1,
                    0,
                    0,
                ] {
                    list.long(v);
                }
                store.put(&path, data)?;
            }
            store.put("memory://store/list", list.file(list_schema(false), &[], 2))?;
            let result = crate::read_snapshot(&store, &meta, &snap);
            if content == 2 && seq == 6 {
                assert!(result.unwrap_err().to_string().contains("equality"));
            } else {
                let state = result?;
                assert_eq!(state.masks.contains_key(target), content == 1 && seq >= 5);
                assert_eq!(state.files[&1].file_sequence_number, Some(9));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod retention_tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use super::*;
    use crate::DataFile;
    use crate::MemoryStore;
    use crate::catalog::apply_catalog_updates;
    use crate::catalog::commit_request;
    use crate::catalog::initial_table_metadata;

    struct CountingStore {
        inner: MemoryStore,
        puts: AtomicUsize,
        gets: AtomicUsize,
    }

    impl CountingStore {
        fn new() -> Self {
            Self {
                inner: MemoryStore::default(),
                puts: AtomicUsize::new(0),
                gets: AtomicUsize::new(0),
            }
        }

        fn reset_counts(&self) {
            self.puts.store(0, Ordering::SeqCst);
            self.gets.store(0, Ordering::SeqCst);
        }

        fn counts(&self) -> (usize, usize) {
            (
                self.puts.load(Ordering::SeqCst),
                self.gets.load(Ordering::SeqCst),
            )
        }
    }

    impl Store for CountingStore {
        fn root(&self) -> &str {
            self.inner.root()
        }
        fn put(&self, path: &str, bytes: Vec<u8>) -> Result<()> {
            self.puts.fetch_add(1, Ordering::SeqCst);
            self.inner.put(path, bytes)
        }
        fn get(&self, path: &str) -> Result<bytes::Bytes> {
            self.gets.fetch_add(1, Ordering::SeqCst);
            self.inner.get(path)
        }
        fn get_bounded(&self, path: &str, limit: usize) -> Result<bytes::Bytes> {
            self.gets.fetch_add(1, Ordering::SeqCst);
            self.inner.get_bounded(path, limit)
        }
        fn delete(&self, path: &str) -> Result<()> {
            self.inner.delete(path)
        }
        fn get_with_etag(
            &self,
            path: &str,
            limit: usize,
        ) -> Result<Option<(bytes::Bytes, crate::ETag)>> {
            self.gets.fetch_add(1, Ordering::SeqCst);
            self.inner.get_with_etag(path, limit)
        }
        fn put_if_match(&self, path: &str, b: Vec<u8>, etag: &str) -> Result<crate::ETag> {
            self.puts.fetch_add(1, Ordering::SeqCst);
            self.inner.put_if_match(path, b, etag)
        }
        fn put_if_none_match(&self, path: &str, b: Vec<u8>) -> Result<crate::ETag> {
            self.puts.fetch_add(1, Ordering::SeqCst);
            self.inner.put_if_none_match(path, b)
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
            self.inner.list_prefix(prefix)
        }
    }

    fn base_v3_state() -> State {
        State {
            version: 3,
            slot: "slot".into(),
            schema: json!({
                "type": "struct",
                "schema-id": 0,
                "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}],
                "identifier-field-ids": [1]
            }),
            last_column: 1,
            ..Default::default()
        }
    }

    fn add_data_file(store_root: &str, state: &mut State, count: u64) -> u32 {
        state.next_file += 1;
        let id = state.next_file;
        state.files.insert(
            id,
            DataFile {
                path: format!("{store_root}/data/f{id}.parquet"),
                count,
                size: 1024,
                first_row: None,
                snapshot: state.id,
                sequence: state.sequence,
                file_sequence_number: Some(state.sequence),
                lsn: state.lsn,
                delete: None,
            },
        );
        id
    }

    fn decode_spec(
        store: &CountingStore,
        meta: &Value,
    ) -> Vec<goose_iceberg_spec::manifest::Entry> {
        let table =
            goose_iceberg_spec::TableMetadata::parse(&serde_json::to_vec(meta).unwrap()).unwrap();
        let snap = table.current().unwrap();
        let list_bytes = store.inner.get(&snap.manifest_list).unwrap();
        let list = goose_iceberg_spec::manifest::decode_list(snap, &list_bytes).unwrap();
        let mut objects = BTreeMap::new();
        for m in &list {
            objects.insert(
                m.manifest_path.clone(),
                store.inner.get(&m.manifest_path).unwrap().to_vec(),
            );
        }
        goose_iceberg_spec::manifest::decode_with_writers(&table, snap, &list_bytes, &objects)
            .unwrap()
            .entries
    }

    #[test]
    fn mature_shards_retained_with_o1_puts_selective_invalidation_and_v3_lineage() -> Result<()> {
        let store = CountingStore::new();
        let mut state = base_v3_state();
        let mut meta = initial_table_metadata(store.root(), &state)?;

        // Snapshot 1: 2,050 files -> 2 mature 1,024-file shards + 1 small 2-file tail shard.
        state = state.successor();
        state.lsn = 10;
        for _ in 0..2050 {
            add_data_file(store.root(), &mut state, 10);
        }
        state.allocate(&meta)?;
        let req1 = commit_request(&store, &meta, 0, &state, "append")?;
        let snap1 = req1["updates"]
            .as_array()
            .unwrap()
            .iter()
            .find(|u| u["action"] == "add-snapshot")
            .unwrap()["snapshot"]
            .clone();
        let staged1: Vec<String> = serde_json::from_str(
            snap1["summary"]["postberg.staged-manifests"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(staged1.len(), 3);
        apply_catalog_updates(store.root(), &mut meta, &req1, None)?;
        let prev1 = state.id;

        // Snapshot 2: append 1 file -> 2 mature shards retained verbatim; ONLY 1 delta shard + 1
        // list PUT, 0 GETs!
        store.reset_counts();
        state = state.successor();
        state.lsn = 20;
        add_data_file(store.root(), &mut state, 10);
        state.allocate(&meta)?;
        let req2 = commit_request(&store, &meta, prev1, &state, "append")?;
        let (puts2, gets2) = store.counts();
        assert_eq!(puts2, 2, "expected 1 delta manifest + 1 manifest list PUT");
        assert_eq!(gets2, 0, "expected 0 store GETs from warm retention cache");
        let snap2 = req2["updates"]
            .as_array()
            .unwrap()
            .iter()
            .find(|u| u["action"] == "add-snapshot")
            .unwrap()["snapshot"]
            .clone();
        let staged2: Vec<String> = serde_json::from_str(
            snap2["summary"]["postberg.staged-manifests"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        // Retained prior shards MUST NEVER appear in postberg.staged-manifests (rollback safety).
        assert_eq!(staged2.len(), 1);
        assert!(!staged2.contains(&staged1[0]));
        assert!(!staged2.contains(&staged1[1]));
        apply_catalog_updates(store.root(), &mut meta, &req2, None)?;
        let prev2 = state.id;

        // Both postberg raw::read_snapshot and goose-iceberg-spec decode_with_writers must decode
        // all 2,051 files with exact v3 _row_id lineage [0, 10, ..., 20500].
        let recovered2 = crate::raw::read_snapshot(&store.inner, &meta, &snap2)?;
        assert_eq!(recovered2.files.len(), 2051);
        let spec_entries2 = decode_spec(&store, &meta);
        assert_eq!(spec_entries2.len(), 2051);
        let mut first_rows: Vec<u64> = spec_entries2.iter().map(|e| e.first_row.unwrap()).collect();
        first_rows.sort_unstable();
        let expected_rows: Vec<u64> = (0..2051u64).map(|i| i * 10).collect();
        assert_eq!(first_rows, expected_rows);

        // Snapshot 3: remove 1 file from shard 0 (file id 1) + clear cache to exercise cold reload.
        // Only shard 0 is invalidated; shard 1 MUST remain retained verbatim!
        {
            let mut cache = retention_cache().lock().unwrap();
            cache.lists = BoundedMap::default();
            cache.shards = BoundedMap::default();
        }
        store.reset_counts();
        state = state.successor();
        state.lsn = 30;
        let removed_file = state.files.remove(&1).unwrap();
        state.removed.push(removed_file);
        state.allocate(&meta)?;
        let req3 = commit_request(&store, &meta, prev2, &state, "overwrite")?;
        let snap3 = req3["updates"]
            .as_array()
            .unwrap()
            .iter()
            .find(|u| u["action"] == "add-snapshot")
            .unwrap()["snapshot"]
            .clone();
        let staged3: Vec<String> = serde_json::from_str(
            snap3["summary"]["postberg.staged-manifests"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        // Shard 1 is retained (not in staged3); shard 0's 1,023 survivors + 3 tail + 1 deleted =
        // 1,027 entries -> 2 newly staged shards (1,024 + 3) instead of 3!
        assert_eq!(staged3.len(), 2);
        assert!(!staged3.contains(&staged1[1]));
        let list3 =
            crate::raw::avro_records(&store.inner, snap3["manifest-list"].as_str().unwrap())?;
        let list3_paths: Vec<&str> = list3
            .iter()
            .map(|r| r["manifest_path"].as_str().unwrap())
            .collect();
        assert!(list3_paths.contains(&staged1[1].as_str()));
        assert!(!list3_paths.contains(&staged1[0].as_str()));
        apply_catalog_updates(store.root(), &mut meta, &req3, None)?;

        let recovered3 = crate::raw::read_snapshot(&store.inner, &meta, &snap3)?;
        assert_eq!(recovered3.files.len(), 2050);
        let spec_entries3 = decode_spec(&store, &meta);
        assert_eq!(spec_entries3.len(), 2050);
        assert!(spec_entries3.iter().all(|e| e.first_row != Some(0)));
        Ok(())
    }

    #[test]
    fn v2_to_v3_upgrade_and_tombstone_shards_are_not_retained() -> Result<()> {
        let store = CountingStore::new();
        // Build a mature 1,024-file v2 snapshot.
        let mut state = State {
            version: 2,
            ..base_v3_state()
        };
        let mut meta = initial_table_metadata(store.root(), &state)?;
        state = state.successor();
        state.lsn = 10;
        for _ in 0..1024 {
            add_data_file(store.root(), &mut state, 5);
        }
        state.allocate(&meta)?;
        let req1 = commit_request(&store, &meta, 0, &state, "append")?;
        let snap1 = req1["updates"]
            .as_array()
            .unwrap()
            .iter()
            .find(|u| u["action"] == "add-snapshot")
            .unwrap()["snapshot"]
            .clone();
        let staged1: Vec<String> = serde_json::from_str(
            snap1["summary"]["postberg.staged-manifests"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(staged1.len(), 1);
        apply_catalog_updates(store.root(), &mut meta, &req1, None)?;
        let prev1 = state.id;

        // Upgrade metadata + state to v3: v2 shard MUST NOT be retained because all files need
        // v3 row-ID assignment (`s.inherited`) and v3 manifest header format.
        meta["format-version"] = json!(3);
        meta["next-row-id"] = json!(0);
        state.version = 3;
        state = state.successor();
        state.lsn = 20;
        state.allocate(&meta)?;
        let req2 = commit_request(&store, &meta, prev1, &state, "append")?;
        let snap2 = req2["updates"]
            .as_array()
            .unwrap()
            .iter()
            .find(|u| u["action"] == "add-snapshot")
            .unwrap()["snapshot"]
            .clone();
        let staged2: Vec<String> = serde_json::from_str(
            snap2["summary"]["postberg.staged-manifests"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(staged2.len(), 1);
        assert_ne!(staged2[0], staged1[0]);
        apply_catalog_updates(store.root(), &mut meta, &req2, None)?;
        let entries = decode_spec(&store, &meta);
        assert_eq!(entries.len(), 1024);
        assert!(entries.iter().all(|e| e.first_row.is_some()));
        Ok(())
    }
}
