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

//! Decode Iceberg Avro object containers using their writer schemas. This
//! module has no dependency on the snapshot cache or the manifest encoder.
use std::collections::BTreeMap;

use exn::OptionExt;
use exn::ResultExt;
use exn::ensure;
use serde_json::Value;

use crate::DataFile;
use crate::DeleteFile;
use crate::IcebergError;
use crate::Result;
use crate::State;
use crate::Store;
use crate::read_positions_filtered;

// apache-avro treats EOF during a block-count varint as a clean end.
// Check the container framing independently before trusting its iterator.
fn framing(bytes: &[u8]) -> Result<usize> {
    fn take<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
        let (head, tail) = input
            .split_at_checked(len)
            .ok_or_raise(|| IcebergError::new("truncated Avro"))?;
        *input = tail;
        Ok(head)
    }
    fn long(input: &mut &[u8]) -> Result<i64> {
        let mut n = 0u64;
        for shift in (0..64).step_by(7) {
            let b = take(input, 1)?[0];
            ensure!(
                shift != 63 || b <= 1,
                IcebergError::new("invalid Avro integer")
            );
            n |= ((b & 127) as u64) << shift;
            if b < 128 {
                return Ok(((n >> 1) as i64) ^ -((n & 1) as i64));
            }
        }
        exn::bail!(IcebergError::new("invalid Avro varint"))
    }
    let mut input = bytes;
    ensure!(
        take(&mut input, 4)? == b"Obj\x01",
        IcebergError::new("bad Avro header")
    );
    loop {
        let n = long(&mut input)?;
        if n == 0 {
            break;
        }
        if n < 0 {
            let len = usize::try_from(long(&mut input)?)
                .or_raise(|| IcebergError::new("integer out of range"))?;
            take(&mut input, len)?;
            continue;
        }
        for _ in 0..n {
            for _ in 0..2 {
                let len = usize::try_from(long(&mut input)?)
                    .or_raise(|| IcebergError::new("integer out of range"))?;
                take(&mut input, len)?;
            }
        }
    }
    let marker = take(&mut input, 16)?;
    let mut total = 0usize;
    while !input.is_empty() {
        let count = usize::try_from(long(&mut input)?)
            .or_raise(|| IcebergError::new("integer out of range"))?;
        let len = usize::try_from(long(&mut input)?)
            .or_raise(|| IcebergError::new("integer out of range"))?;
        ensure!(
            count > 0 && len <= 16 << 20,
            IcebergError::new("invalid Avro block")
        );
        total = total
            .checked_add(count)
            .ok_or_raise(|| IcebergError::new("Avro count overflow"))?;
        take(&mut input, len)?;
        ensure!(
            take(&mut input, 16)? == marker,
            IcebergError::new("bad Avro sync marker")
        );
    }
    Ok(total)
}
fn records(bytes: &[u8]) -> Result<impl Iterator<Item = Result<Value>> + '_> {
    let mut remaining = framing(bytes)?;
    let mut reader =
        apache_avro::Reader::new(bytes).or_raise(|| IcebergError::new("Avro operation failed"))?;
    Ok(std::iter::from_fn(move || match reader.next() {
        Some(record) => Some((|| {
            remaining = remaining
                .checked_sub(1)
                .ok_or_raise(|| IcebergError::new("extra Avro entry"))?;
            Value::try_from(record.or_raise(|| IcebergError::new("Avro operation failed"))?)
                .or_raise(|| IcebergError::new("Avro operation failed"))
        })()),
        None if remaining != 0 => {
            remaining = 0;
            Some(Err(exn::Exn::new(IcebergError::new(
                "incomplete Avro container",
            ))))
        }
        None => None,
    }))
}
pub fn avro_records(store: &dyn Store, path: &str) -> Result<Vec<Value>> {
    records(&store.get_bounded(path, 16 << 20)?)?.collect()
}

fn number(v: &Value, name: &str) -> Result<u64> {
    v[name]
        .as_u64()
        .ok_or_raise(|| IcebergError::new(format!("invalid Iceberg {name}")))
}
fn string<'a>(v: &'a Value, name: &str) -> Result<&'a str> {
    v[name]
        .as_str()
        .ok_or_raise(|| IcebergError::new(format!("invalid Iceberg {name}")))
}

/// Resolve a branch or tag without changing the identity of any object URI.
pub fn read_raw_table_state(
    store: &dyn Store,
    meta: &Value,
    target_ref: &str,
) -> Result<Option<State>> {
    if !meta.is_null() {
        crate::catalog::validate_descriptor(meta)?;
    }
    let id = if let Some(reference) = meta["refs"].get(target_ref) {
        number(reference, "snapshot-id")?
    } else {
        ensure!(
            target_ref == "main",
            IcebergError::new("unknown Iceberg ref")
        );
        crate::current(meta)
    };
    if id == 0 {
        return Ok(None);
    }
    let snap = meta["snapshots"]
        .as_array()
        .ok_or_raise(|| IcebergError::new("missing snapshots"))?
        .iter()
        .find(|s| s["snapshot-id"] == id)
        .ok_or_raise(|| IcebergError::new("missing referenced snapshot"))?;
    Ok(Some(read_snapshot(store, meta, snap)?))
}

pub const DESCRIPTOR_LIMIT: usize = 32 << 20;
pub const MASK_LIMIT: usize = 32 << 20;
pub const TARGET_COST: usize = 136;
pub(crate) const POSITION_COST: usize = 32;

fn descriptor(total: &mut usize, path: &str) -> Result<()> {
    *total += path.len() + 512;
    ensure!(
        *total <= DESCRIPTOR_LIMIT,
        IcebergError::new("descriptor capacity exceeded")
    );
    Ok(())
}

/// Apply the same aggregate limits before staging manifests and on cold
/// recovery. Charge each retained descriptor, but count the positions
/// in a shared object only once.
pub fn validate_capacity(state: &State) -> Result<()> {
    delete_footprint(state).map(drop)
}

/// Aggregate decoded mask bound and largest single-object read. Use the
/// same descriptor validation and shared-object accounting for admission.
pub fn delete_footprint(state: &State) -> Result<(usize, usize)> {
    let mut read = 0;
    let mut descriptors = 0;
    let mut masks = 0u64;
    let mut seen = std::collections::BTreeSet::new();
    for f in state.files.values() {
        descriptor(&mut descriptors, &f.path)?;
        ensure!(
            f.count <= u32::MAX as u64,
            IcebergError::new("oversized recovery input")
        );
        for d in f.delete.iter().chain(
            state
                .additional_positions
                .get(&f.path)
                .into_iter()
                .flatten(),
        ) {
            masks += (f.path.len() + TARGET_COST) as u64;
            descriptor(&mut descriptors, &d.path)?;
            if seen.insert((&d.path, d.offset)) {
                read = read.max(d.read_scratch()?);
                if d.length == 0 {
                    ensure!(
                        d.count <= 2_000_000,
                        IcebergError::new("oversized position deletes")
                    );
                    // Upper bound for one sparse Roaring container per u32 position.
                    masks += d.count * POSITION_COST as u64;
                } else {
                    ensure!(d.length as u64 <= d.size, IcebergError::new("oversized DV"));
                    masks += d.length as u64;
                }
            }
            ensure!(
                masks <= MASK_LIMIT as u64,
                IcebergError::new("delete mask capacity exceeded")
            );
        }
    }
    Ok((masks as usize, read))
}

pub fn read_snapshot(store: &dyn Store, meta: &Value, snap: &Value) -> Result<State> {
    let mut remaining = MASK_LIMIT;
    recover_snapshot(store, meta, snap, &mut remaining)
}

fn recover_snapshot(
    store: &dyn Store,
    meta: &Value,
    snap: &Value,
    remaining: &mut usize,
) -> Result<State> {
    let mut charge = |n| -> Result<()> {
        *remaining = remaining
            .checked_sub(n)
            .ok_or_raise(|| IcebergError::new("delete mask capacity exceeded"))?;
        Ok(())
    };
    let version = u8::try_from(number(meta, "format-version")?)
        .or_raise(|| IcebergError::new("integer out of range"))?;
    ensure!(
        matches!(version, 2 | 3),
        IcebergError::new("unsupported format version")
    );
    let summary = &snap["summary"];
    let epoch = snap["schema-id"]
        .as_u64()
        .unwrap_or(number(meta, "current-schema-id")?);
    let schema = meta["schemas"]
        .as_array()
        .ok_or_raise(|| IcebergError::new("missing schemas"))?
        .iter()
        .find(|s| s["schema-id"] == epoch)
        .ok_or_raise(|| IcebergError::new("unknown schema"))?
        .clone();
    let mut s = State {
        id: number(snap, "snapshot-id")?,
        sequence: number(snap, "sequence-number")?,
        version,
        first_row: snap["first-row-id"].as_u64(),
        raw_dictionary: true,
        next_row: if version == 3 {
            number(meta, "next-row-id")?
        } else {
            0
        },
        last_column: i32::try_from(
            meta["last-column-id"]
                .as_i64()
                .ok_or_raise(|| IcebergError::new("missing last-column-id"))?,
        )
        .or_raise(|| IcebergError::new("integer out of range"))?,
        schema,
        epoch: u32::try_from(epoch).or_raise(|| IcebergError::new("integer out of range"))?,
        ..Default::default()
    };
    if let Some(text) = summary["postberg.lsn"].as_str() {
        let (hi, lo) = text
            .split_once('/')
            .ok_or_raise(|| IcebergError::new("invalid snapshot LSN"))?;
        s.lsn = (u32::from_str_radix(hi, 16).or_raise(|| IcebergError::new("invalid integer"))?
            as u64)
            << 32
            | u32::from_str_radix(lo, 16).or_raise(|| IcebergError::new("invalid integer"))? as u64;
        s.slot = string(summary, "postberg.slot")?.into();
        if let Some(rel) = summary["postberg.relation"].as_str() {
            s.relation = serde_json::from_str(rel)
                .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))?;
        }
        if let Some(gen_text) = summary["postberg.reset_generation"].as_str() {
            s.reset_generation = gen_text
                .parse::<u64>()
                .or_raise(|| IcebergError::new("invalid integer"))?;
        }
        if let Some(epoch) = summary["postberg.schema_epoch"].as_str() {
            s.epoch = epoch
                .parse::<u32>()
                .or_raise(|| IcebergError::new("invalid integer"))?;
        }
    }
    let mut paths = BTreeMap::new();
    let mut equalities = vec![];
    let mut deletes = vec![];
    use sha2::Digest;
    let list = store.get_bounded(string(snap, "manifest-list")?, 16 << 20)?;
    ensure!(
        list.len() <= 16 << 20,
        IcebergError::new("oversized manifest list")
    );
    if let Some(hash) = summary.get("postberg.manifest-list-sha256") {
        ensure!(
            *hash == hex::encode(sha2::Sha256::digest(&list)),
            IcebergError::new("manifest list digest mismatch")
        );
    }
    let mut descriptors = 0;
    let mut allocation = s.first_row;
    for m in records(&list)? {
        let m = m?;
        let spec = number(&m, "partition_spec_id")?;
        let global = spec == 0
            || meta["partition-specs"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|p| p["spec-id"] == spec && p["fields"] == serde_json::json!([]));
        let assigned = m["first_row_id"].as_u64();
        let mut row = assigned.or(allocation);
        let length = number(&m, "manifest_length")?;
        ensure!(
            length <= 16 << 20,
            IcebergError::new("oversized manifest shard")
        );
        let bytes = store.get_bounded(
            string(&m, "manifest_path")?,
            usize::try_from(length).or_raise(|| IcebergError::new("integer out of range"))?,
        )?;
        ensure!(
            bytes.len() as u64 == length,
            IcebergError::new("manifest length mismatch")
        );
        let mut files = [0u64; 3];
        let mut rows = [0u64; 3];
        for e in records(&bytes)? {
            let e = e?;
            let status = number(&e, "status")?;
            ensure!(
                status <= 2,
                IcebergError::new("unknown manifest entry status")
            );
            files[status as usize] += 1;
            rows[status as usize] = rows[status as usize]
                .checked_add(number(&e["data_file"], "record_count")?)
                .ok_or_raise(|| IcebergError::new("row count overflow"))?;
            ensure!(
                (number(&e["data_file"], "content")? != 0) as u64 == number(&m, "content")?,
                IcebergError::new("manifest content mismatch")
            );
            if status == 2 {
                continue;
            }
            let f = &e["data_file"];
            ensure!(
                f["partition"].is_object(),
                IcebergError::new("invalid partition")
            );
            let partition = (spec, f["partition"].clone());
            let inherited = |field: &str, default: &str| -> Result<u64> {
                if !e[field].is_null() {
                    return number(&e, field);
                }
                ensure!(
                    status == 1 || field == "snapshot_id",
                    IcebergError::new("missing existing sequence")
                );
                number(&m, default)
            };
            let snapshot = inherited("snapshot_id", "added_snapshot_id")?;
            let sequence = inherited("sequence_number", "sequence_number")?;
            let file_sequence_number = Some(inherited("file_sequence_number", "sequence_number")?);
            let path = string(f, "file_path")?;
            descriptor(&mut descriptors, path)?;
            let path = path.to_owned();
            let count = number(f, "record_count")?;
            let size = number(f, "file_size_in_bytes")?;
            match number(f, "content")? {
                0 => {
                    ensure!(
                        f["file_format"] == "PARQUET",
                        IcebergError::new("unsupported data format")
                    );
                    if spec != 0 || f["partition"] != serde_json::json!({}) {
                        s.partitions.insert(path.clone(), partition);
                    }
                    let mut first_row = f["first_row_id"].as_u64();
                    if first_row.is_none()
                        && let Some(n) = row
                    {
                        first_row = Some(n);
                        row = Some(
                            n.checked_add(count)
                                .ok_or_raise(|| IcebergError::new("row ID overflow"))?,
                        );
                    }
                    if version == 3 && !snap["first-row-id"].is_null() {
                        ensure!(
                            first_row
                                .and_then(|n| n.checked_add(count))
                                .is_some_and(|n| n <= s.next_row),
                            IcebergError::new("invalid v3 file lineage")
                        );
                    }
                    s.next_file = s
                        .next_file
                        .checked_add(1)
                        .ok_or_raise(|| IcebergError::new("file id overflow"))?;
                    ensure!(
                        paths.insert(path.clone(), s.next_file).is_none(),
                        IcebergError::new("duplicate file")
                    );
                    s.files.insert(
                        s.next_file,
                        DataFile {
                            path,
                            size,
                            count,
                            snapshot,
                            sequence,
                            file_sequence_number,
                            first_row,
                            lsn: s.lsn,
                            delete: None,
                        },
                    );
                }
                1 => {
                    let (target, offset, length) = if f["file_format"] == "PUFFIN" {
                        ensure!(version == 3, IcebergError::new("v2 DV"));
                        let target = string(f, "referenced_data_file")?;
                        let length = usize::try_from(number(f, "content_size_in_bytes")?)
                            .or_raise(|| IcebergError::new("integer out of range"))?;
                        ensure!(
                            length != 0 && length as u64 <= size && size <= 64 << 20,
                            IcebergError::new("invalid DV size")
                        );
                        charge(target.len() + TARGET_COST + length)?;
                        (
                            Some(target.to_owned()),
                            usize::try_from(number(f, "content_offset")?)
                                .or_raise(|| IcebergError::new("integer out of range"))?,
                            length,
                        )
                    } else {
                        ensure!(
                            f["file_format"] == "PARQUET",
                            IcebergError::new("unsupported position delete")
                        );
                        ensure!(
                            size <= 64 << 20 && count <= 2_000_000,
                            IcebergError::new("oversized position deletes")
                        );
                        (f["referenced_data_file"].as_str().map(str::to_owned), 0, 0)
                    };
                    deletes.push((
                        target,
                        partition,
                        DeleteFile {
                            path,
                            size,
                            count,
                            snapshot,
                            sequence,
                            file_sequence_number,
                            offset,
                            length,
                        },
                    ));
                }
                2 => equalities.push((partition, global, sequence)),
                _ => exn::bail!(IcebergError::new("unsupported content type")),
            }
        }
        if version == 3
            && m["content"] == 0
            && let Some(start) = allocation
            && let Some(end) = row
        {
            // Pre-upgrade lists have no allocation at all. In v3, a
            // carried manifest below this snapshot's range keeps its ID.
            if assigned.is_none_or(|n| n >= start) {
                allocation = Some(end);
            }
        }
        for (i, kind) in ["existing", "added", "deleted"].iter().enumerate() {
            ensure!(
                number(&m, &format!("{kind}_files_count"))? == files[i]
                    && number(&m, &format!("{kind}_rows_count"))? == rows[i],
                IcebergError::new(format!("manifest {kind} count mismatch"))
            );
        }
    }
    let mut puffin: Option<(String, bytes::Bytes, Vec<crate::Blob>)> = None;
    let unpartitioned = (0, serde_json::json!({}));
    for (partition, global, seq) in equalities {
        ensure!(
            !s.files.values().any(|f| f.sequence < seq
                && (global || s.partitions.get(&f.path).unwrap_or(&unpartitioned) == &partition)),
            IcebergError::new("applicable equality delete requires full evaluation")
        );
    }
    // A valid DV supersedes *all* matching legacy position objects,
    // independently of manifest ordering. Each legacy URI is opened once.
    deletes.sort_by(|a, b| (a.2.length == 0, &a.2.path).cmp(&(b.2.length == 0, &b.2.path)));
    let mut seen = std::collections::BTreeSet::new();
    for (target, partition, delete) in deletes {
        let dv = delete.length != 0;
        ensure!(
            seen.insert((delete.path.clone(), delete.offset)),
            IcebergError::new("duplicate delete descriptor")
        );
        let masks = if dv {
            let path = target
                .as_ref()
                .ok_or_raise(|| IcebergError::new("missing DV target"))?;
            if puffin.as_ref().is_none_or(|(p, _, _)| p != &delete.path) {
                let bytes = store.get_bounded(
                    &delete.path,
                    usize::try_from(delete.size)
                        .or_raise(|| IcebergError::new("integer out of range"))?,
                )?;
                let blobs = crate::puffin_blobs(&bytes)?;
                puffin = Some((delete.path.clone(), bytes, blobs));
            }
            let (_, bytes, blobs) = puffin.as_ref().unwrap();
            let mask = crate::formats::indexed_vector(bytes, blobs, &delete, path)?;
            [(path.clone(), mask)].into()
        } else {
            puffin = None;
            let data = store.get_bounded(
                &delete.path,
                usize::try_from(delete.size)
                    .or_raise(|| IcebergError::new("integer out of range"))?,
            )?;
            ensure!(
                data.len() as u64 == delete.size,
                IcebergError::new("position delete size mismatch")
            );
            let (masks, total) = read_positions_filtered(
                data,
                |p| {
                    let Some(id) = paths.get(p) else {
                        return false;
                    };
                    let f = &s.files[id];
                    let matches = target.as_ref().is_none_or(|t| t == p)
                        && s.partitions.get(p).unwrap_or(&unpartitioned) == &partition;
                    matches
                        && f.sequence <= delete.sequence
                        && !f.delete.as_ref().is_some_and(|d| d.length != 0)
                },
                &mut charge,
            )?;
            ensure!(
                total == delete.count,
                IcebergError::new("position count mismatch")
            );
            masks
        };
        for (i, (path, mask)) in masks.into_iter().enumerate() {
            let Some(id) = paths.get(&path) else {
                ensure!(!dv, IcebergError::new("missing DV target"));
                continue;
            };
            let f = s.files.get_mut(id).unwrap();
            let matches = target.as_ref().is_none_or(|p| p == &path)
                && s.partitions.get(&path).unwrap_or(&unpartitioned) == &partition;
            ensure!(!dv || matches, IcebergError::new("DV partition mismatch"));
            if !matches || f.sequence > delete.sequence {
                continue;
            }
            if f.delete.as_ref().is_some_and(|d| d.length != 0) {
                ensure!(!dv, IcebergError::new("duplicate DV"));
                continue;
            }
            ensure!(
                mask.max().is_none_or(|p| p < f.count),
                IcebergError::new("out of range delete")
            );
            if i > 0 {
                descriptor(&mut descriptors, &delete.path)?;
            }
            if f.delete.is_some() {
                s.additional_positions
                    .entry(path.clone())
                    .or_default()
                    .push(delete.clone());
            } else {
                f.delete = Some(delete.clone());
            }
            *s.masks.entry(path).or_default() |= mask;
        }
    }
    for (&id, f) in &s.files {
        if let Some(mask) = s.masks.get(&f.path) {
            s.stats.entry(id).or_default().set_mask(
                mask,
                1 + u32::try_from(s.additional_positions.get(&f.path).map_or(0, Vec::len))
                    .or_raise(|| IcebergError::new("integer out of range"))?,
            );
        }
    }
    validate_capacity(&s)?;
    Ok(s)
}

struct ValidatedManifest {
    length: u64,
    content: u64,
    files: [u64; 3],
    rows: [u64; 3],
}

const DEFAULT_GC_MARK_BUDGET: usize = 64 << 20;

/// Bounded per-traversal cache of validated manifest metadata (length, content,
/// and entry/row counts) plus aggregate byte budget across both cached manifest
/// headers and the caller's deduplicated mark set.
pub struct ValidatedManifestCache {
    manifests: BTreeMap<String, ValidatedManifest>,
    budget: usize,
    used: usize,
}

impl Default for ValidatedManifestCache {
    fn default() -> Self {
        Self::with_budget(DEFAULT_GC_MARK_BUDGET)
    }
}

impl ValidatedManifestCache {
    pub fn with_budget(budget: usize) -> Self {
        Self {
            manifests: BTreeMap::new(),
            budget,
            used: 0,
        }
    }

    pub fn used(&self) -> usize {
        self.used
    }

    pub fn charge(&mut self, bytes: usize) -> Result<()> {
        let next = self
            .used
            .checked_add(bytes)
            .ok_or_raise(|| IcebergError::new("GC mark inventory overflow"))?;
        ensure!(
            next <= self.budget,
            IcebergError::new("GC mark inventory exceeds memory budget")
        );
        self.used = next;
        Ok(())
    }
}

/// Validate a snapshot's manifest-list digest, manifest lengths, entry
/// statuses/contents, and declared existing/added/deleted file and row counts,
/// streaming all live paths (manifest-list, manifest files, and non-deleted
/// data/delete objects) directly into `marks`.
pub fn collect_validated_snapshot_paths(
    store: &dyn Store,
    snap: &Value,
    cache: &mut ValidatedManifestCache,
    marks: &mut std::collections::BTreeSet<String>,
) -> Result<()> {
    use sha2::Digest;

    let list_path = string(snap, "manifest-list")?;
    if !marks.contains(list_path) {
        cache.charge(list_path.len().saturating_add(64))?;
        marks.insert(list_path.to_owned());
    }
    let list = store.get_bounded(list_path, 16 << 20)?;
    ensure!(
        list.len() <= 16 << 20,
        IcebergError::new("oversized manifest list")
    );
    if let Some(hash) = snap
        .get("summary")
        .and_then(|s| s.get("postberg.manifest-list-sha256"))
    {
        ensure!(
            *hash == hex::encode(sha2::Sha256::digest(&list)),
            IcebergError::new("manifest list digest mismatch")
        );
    }
    for m in records(&list)? {
        let m = m?;
        let manifest_path = string(&m, "manifest_path")?;
        let length = number(&m, "manifest_length")?;
        ensure!(
            length <= 16 << 20,
            IcebergError::new("oversized manifest shard")
        );
        let manifest_content = number(&m, "content")?;
        if !marks.contains(manifest_path) {
            cache.charge(manifest_path.len().saturating_add(64))?;
            marks.insert(manifest_path.to_owned());
        }
        if let Some(cached) = cache.manifests.get(manifest_path) {
            ensure!(
                cached.length == length,
                IcebergError::new("manifest length mismatch")
            );
            ensure!(
                cached.content == manifest_content,
                IcebergError::new("manifest content mismatch")
            );
            for (i, kind) in ["existing", "added", "deleted"].iter().enumerate() {
                ensure!(
                    number(&m, &format!("{kind}_files_count"))? == cached.files[i]
                        && number(&m, &format!("{kind}_rows_count"))? == cached.rows[i],
                    IcebergError::new(format!("manifest {kind} count mismatch"))
                );
            }
            continue;
        }
        let bytes = store.get_bounded(
            manifest_path,
            usize::try_from(length).or_raise(|| IcebergError::new("integer out of range"))?,
        )?;
        ensure!(
            bytes.len() as u64 == length,
            IcebergError::new("manifest length mismatch")
        );
        let mut files = [0u64; 3];
        let mut rows = [0u64; 3];
        for e in records(&bytes)? {
            let e = e?;
            let status = number(&e, "status")?;
            ensure!(
                status <= 2,
                IcebergError::new("unknown manifest entry status")
            );
            files[status as usize] += 1;
            rows[status as usize] = rows[status as usize]
                .checked_add(number(&e["data_file"], "record_count")?)
                .ok_or_raise(|| IcebergError::new("row count overflow"))?;
            ensure!(
                (number(&e["data_file"], "content")? != 0) as u64 == manifest_content,
                IcebergError::new("manifest content mismatch")
            );
            if status != 2 {
                let fp = string(&e["data_file"], "file_path")?;
                if !marks.contains(fp) {
                    cache.charge(fp.len().saturating_add(64))?;
                    marks.insert(fp.to_owned());
                }
            }
        }
        for (i, kind) in ["existing", "added", "deleted"].iter().enumerate() {
            ensure!(
                number(&m, &format!("{kind}_files_count"))? == files[i]
                    && number(&m, &format!("{kind}_rows_count"))? == rows[i],
                IcebergError::new(format!("manifest {kind} count mismatch"))
            );
        }
        cache.charge(manifest_path.len().saturating_add(128))?;
        cache.manifests.insert(
            manifest_path.to_owned(),
            ValidatedManifest {
                length,
                content: manifest_content,
                files,
                rows,
            },
        );
    }
    Ok(())
}

#[test]
fn position_recovery_stops_at_first_unadmitted_target() -> Result<()> {
    use serde_json::json;
    let store = crate::MemoryStore::default();
    let mut state = State {
        version: 2,
        id: 1,
        sequence: 1,
        schema: json!({"schema-id":0,"fields":[]}),
        ..Default::default()
    };
    let vectors: crate::Vectors = (0..1024)
        .map(|i| {
            (
                format!("memory://store/{}-{i:04}", "x".repeat(4096)),
                [0, 1].into_iter().collect(),
            )
        })
        .collect();
    let data = crate::position_deletes(&vectors)?;
    let delete = DeleteFile {
        path: "memory://store/positions".into(),
        count: 2048,
        size: data.len() as u64,
        offset: 0,
        length: 0,
        snapshot: 1,
        sequence: 1,
        file_sequence_number: Some(1),
    };
    store.put(&delete.path, data)?;
    for (i, path) in vectors.keys().enumerate() {
        state.files.insert(
            i as u32,
            DataFile {
                path: path.clone(),
                count: 2,
                size: 1,
                snapshot: 1,
                sequence: 1,
                file_sequence_number: Some(1),
                first_row: None,
                lsn: 0,
                delete: Some(delete.clone()),
            },
        );
    }
    let (list, _, _) = crate::manifest::write(&store, &state, 0)?;
    let meta = json!({"format-version":2,"current-schema-id":0,"schemas":[state.schema],"last-column-id":1});
    let snap = json!({"snapshot-id":1,"sequence-number":1,"manifest-list":list});
    let cost = vectors.keys().next().unwrap().len() + TARGET_COST + 2 * POSITION_COST;
    // Stop both on an unadmitted path and on growth of an existing bitmap.
    for extra in [0, cost - POSITION_COST] {
        let mut remaining = cost * 16 + extra + 1;
        assert!(delete.size < remaining as u64);
        let error = recover_snapshot(&store, &meta, &snap, &mut remaining).unwrap_err();
        assert_eq!(error.to_string(), "delete mask capacity exceeded");
        assert_eq!(remaining, 1);
    }
    let mut remaining = cost * vectors.len();
    assert_eq!(
        recover_snapshot(&store, &meta, &snap, &mut remaining)?.masks,
        vectors
    );
    assert_eq!(remaining, 0);
    Ok(())
}
