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

use arrow_array::Array;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::Schema;
use postberg_iceberg::DeleteFile;
use postberg_iceberg::Vectors;
use postberg_iceberg::position_deletes;
use postberg_iceberg::puffin_blobs;
use postberg_iceberg::read_positions_filtered;
use postberg_iceberg::sorted_parquet;
use postberg_iceberg::write_puffin;
use uuid::Uuid;

use crate::error::failure;
use crate::error::from_exn;
use crate::error::to_iceberg;
use crate::error::to_index;
use crate::*;

// Iceberg v3 reserved field IDs. Compaction preserves physical row lineage
// across arbitrarily many rewrites, even when the new sort order interleaves files.
const LINEAGE: [(&str, i32); 2] = [
    ("_row_id", 2147483540),
    ("_last_updated_sequence_number", 2147483539),
];
fn with_lineage(batch: RecordBatch, values: &[[i64; 2]]) -> Result<RecordBatch> {
    let mut fields = batch.schema().fields().to_vec();
    let mut arrays = batch.columns().to_vec();
    for (i, (name, id)) in LINEAGE.iter().enumerate() {
        let meta =
            std::collections::HashMap::from([("PARQUET:field_id".to_string(), id.to_string())]);
        fields.push(Arc::new(
            Field::new(*name, DataType::Int64, true).with_metadata(meta),
        ));
        arrays.push(Arc::new(Int64Array::from_iter_values(
            values.iter().map(|r| r[i]),
        )));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(failure)
}
fn lineage(batch: &RecordBatch, i: usize, file: &DataFile, pos: u64) -> Result<[i64; 2]> {
    let mut values = [
        file.first_row
            .map_or(Ok(-1), |n| i64::try_from(n + pos).map_err(failure))?,
        file.sequence.try_into().map_err(failure)?,
    ];
    for (n, (_, id)) in LINEAGE.iter().enumerate() {
        if let Some(array) = postberg_iceberg::field_by_id(batch, *id).map_err(from_exn)? {
            let array = array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_raise(|| EngineError::new("invalid row lineage"))?;
            if !array.is_null(i) {
                values[n] = array.value(i);
            }
        }
    }
    Ok(values)
}

#[cfg(test)]
thread_local! {static FOOTERS: std::cell::Cell<usize> = const {std::cell::Cell::new(0)};}

// One cache per immutable table view. Group targets once. On first
// access validate one footer, resolve all its live descriptors by offset,
// and retain only their bounded masks, never a collection of full objects.
#[derive(Default)]
pub(crate) struct DeleteCache {
    targets: Option<BTreeMap<String, Vec<u32>>>,
    objects: BTreeMap<String, Vectors>,
    bytes: usize,
    credits: Credits,
    // Commit and point reads prepay the phase. Scans grow a standalone
    // cache as each object is encountered.
    prepaid: Option<usize>,
}
impl DeleteCache {
    fn retain(&mut self, n: usize) -> Result<()> {
        if let Some(left) = &mut self.prepaid {
            *left = left
                .checked_sub(n)
                .ok_or_raise(|| EngineError::new("delete reservation exceeded"))?;
            Ok(())
        } else {
            self.credits.grow(n)
        }
    }
    fn scratch(&self, d: &DeleteFile) -> Result<Credits> {
        let n = d.read_scratch().map_err(from_exn)?;
        if let Some(left) = self.prepaid {
            ensure!(
                left >= n,
                EngineError::new("delete read exceeds reservation")
            );
            Ok(Credits::default())
        } else {
            Credits::reserve(n)
        }
    }
    fn charge(&mut self, n: usize) -> Result<()> {
        ensure!(
            n <= postberg_iceberg::MASK_LIMIT - self.bytes,
            EngineError::new("delete cache exceeds capacity")
        );
        // Include the retained map, sparse Roaring nodes and working clone.
        self.retain(6 * n)?;
        self.bytes += n;
        Ok(())
    }
    fn puffin(&mut self, store: &dyn Store, s: &State, d: &DeleteFile) -> Result<Vectors> {
        ensure!(
            s.version == 3 && d.size <= 64 << 20,
            EngineError::new("invalid Puffin input")
        );
        if self.targets.is_none() {
            let mut groups = BTreeMap::<String, Vec<u32>>::new();
            self.retain(
                s.files
                    .values()
                    .filter_map(|f| f.delete.as_ref())
                    .map(|d| d.path.len() + 192)
                    .sum(),
            )?;
            for (&id, f) in &s.files {
                if let Some(delete) = &f.delete
                    && delete.length != 0
                {
                    groups.entry(delete.path.clone()).or_default().push(id);
                }
            }
            self.targets = Some(groups);
        }
        let targets = self
            .targets
            .as_mut()
            .unwrap()
            .remove(&d.path)
            .ok_or_raise(|| EngineError::new("missing Puffin targets"))?;
        let _scratch = self.scratch(d)?;
        let data = store
            .get_delete(&d.path, d.size.try_into().map_err(failure)?)
            .map_err(from_exn)?;
        #[cfg(test)]
        FOOTERS.set(FOOTERS.get() + 1);
        let blobs = puffin_blobs(&data).map_err(from_exn)?;
        let mut masks = Vectors::new();
        for id in targets {
            let f = &s.files[&id];
            let descriptor = f.delete.as_ref().unwrap();
            ensure!(
                descriptor.sequence >= f.sequence,
                EngineError::new("stale DV")
            );
            ensure!(
                descriptor.length <= data.len(),
                EngineError::new("oversized DV")
            );
            self.charge(f.path.len() + postberg_iceberg::TARGET_COST + descriptor.length)?;
            let mask = postberg_iceberg::indexed_vector(&data, &blobs, descriptor, &f.path)
                .map_err(from_exn)?;
            ensure!(
                mask.max().is_none_or(|p| p < f.count)
                    && masks.insert(f.path.clone(), mask).is_none(),
                EngineError::new("invalid DV target")
            );
        }
        Ok(masks)
    }
    pub(crate) fn mask(
        &mut self,
        store: &dyn Store,
        s: &State,
        f: &DataFile,
    ) -> Result<Roaring64Bitmap> {
        let mut result = self.single(store, s, f)?;
        if !s.masks.contains_key(&f.path)
            && let Some(extra) = s.additional_positions.get(&f.path)
        {
            for d in extra {
                let mut copy = f.clone();
                copy.delete = Some(d.clone());
                result |= self.single(store, s, &copy)?;
            }
        }
        Ok(result)
    }
    fn single(&mut self, store: &dyn Store, s: &State, f: &DataFile) -> Result<Roaring64Bitmap> {
        if let Some(mask) = s.masks.get(&f.path) {
            return Ok(mask.clone());
        }
        let Some(d) = &f.delete else {
            return Ok(Default::default());
        };
        if !self.objects.contains_key(&d.path) {
            let masks = if d.length != 0 {
                self.puffin(store, s, d)?
            } else {
                ensure!(
                    d.size <= 64 << 20 && d.count <= 2_000_000,
                    EngineError::new("excessive position deletes")
                );
                let _scratch = self.scratch(d)?;
                let mut effective = std::collections::BTreeSet::new();
                effective.insert(f.path.as_str());
                for target in s.files.values() {
                    let primary_match = target
                        .delete
                        .as_ref()
                        .is_some_and(|x| x.length == 0 && x.path == d.path);
                    let has_dv = target.delete.as_ref().is_some_and(|x| x.length != 0);
                    let additional_match = !has_dv
                        && s.additional_positions
                            .get(&target.path)
                            .is_some_and(|list| {
                                list.iter().any(|x| x.length == 0 && x.path == d.path)
                            });
                    if primary_match || additional_match {
                        effective.insert(target.path.as_str());
                    }
                }
                let (masks, total) = read_positions_filtered(
                    store
                        .get_delete(&d.path, d.size.try_into().map_err(failure)?)
                        .map_err(from_exn)?,
                    |path| effective.contains(path),
                    |n| self.charge(n).map_err(to_iceberg),
                )
                .map_err(from_exn)?;
                ensure!(
                    total == d.count,
                    EngineError::new("position count mismatch")
                );
                masks
            };
            self.retain(d.path.len() + 128)?;
            self.objects.insert(d.path.clone(), masks);
        }
        let dv = self.objects[&d.path]
            .get(&f.path)
            .ok_or_raise(|| EngineError::new("missing delete target"))?;
        ensure!(
            d.sequence >= f.sequence && dv.max().is_none_or(|p| p < f.count),
            EngineError::new("invalid deletes")
        );
        Ok(dv.clone())
    }
}

pub(crate) fn point_row(
    store: &dyn Store,
    state: &State,
    relation: &Relation,
    loc: RowLocation,
    pk: &EncodedPk,
    row: &PgTuple,
    spill: &mut dyn FnMut() -> Result<bool>,
) -> Result<(PgTuple, Credits)> {
    // The delete GET and the Parquet read are disjoint phases. No
    // decoded delete object escapes into the coordinator or its clones.
    ensure!(
        !point_deleted(store, state, loc, spill)?,
        EngineError::new("masked TOAST row")
    );
    let credits = Credits::point_read(128 << 20, spill)?;
    let file = &state.files[&loc.file_id];
    let columns = relation
        .columns
        .iter()
        .zip(row)
        .filter(|(c, v)| c.key || **v == postberg_pg::PgValue::Unchanged)
        .map(|(c, _)| c.id)
        .collect::<Vec<_>>();
    let r = relation
        .row(
            &store
                .point(&file.path, file.size, loc.row_pos, &columns)
                .map_err(from_exn)?,
            0,
        )
        .map_err(from_exn)?;
    ensure!(
        key(relation, &r)? == *pk,
        EngineError::new("indexed TOAST key mismatch")
    );
    Ok((r, credits))
}

// Reserve the directory, decoded masks and GET together. Waiting for
// individual allocations after starting the GET could strand partial reads.
fn point_deleted(
    store: &dyn Store,
    state: &State,
    loc: RowLocation,
    spill: &mut dyn FnMut() -> Result<bool>,
) -> Result<bool> {
    let file = state
        .files
        .get(&loc.file_id)
        .ok_or_raise(|| EngineError::new("missing indexed file"))?;
    let pos = u64::from(loc.row_pos);
    ensure!(
        pos < file.count,
        EngineError::new("invalid indexed position")
    );
    let mut scratch = 0usize;
    let mut has_delete = false;
    for d in file.delete.iter().chain(
        state
            .additional_positions
            .get(&file.path)
            .into_iter()
            .flatten(),
    ) {
        has_delete = true;
        scratch = scratch.max(d.read_scratch().map_err(from_exn)?);
    }
    if !has_delete {
        return Ok(false);
    }
    let (masks, _) = postberg_iceberg::delete_footprint(state).map_err(from_exn)?;
    // Even for a single v3 offset, DeleteCache fetches the shared Puffin
    // and validates all live targets against its footer. For v2 files with
    // additional position-delete objects, account for every distinct delete
    // object directory entry and the largest object scratch across the set.
    let budget = Credits::point_read(delete_directory(state) + 6 * masks + scratch, spill)?;
    let mut cache = DeleteCache {
        prepaid: Some(budget.bytes()),
        ..Default::default()
    };
    let deleted = cache.mask(store, state, file)?.contains(pos);
    if !state.masks.contains_key(&file.path) {
        let mut checked = std::collections::BTreeSet::new();
        for d in file
            .delete
            .iter()
            .chain(
                state
                    .additional_positions
                    .get(&file.path)
                    .into_iter()
                    .flatten(),
            )
            .filter(|d| d.length == 0)
        {
            if !checked.insert(d.path.as_str()) {
                continue;
            }
            let masks = cache
                .objects
                .get(&d.path)
                .ok_or_raise(|| EngineError::new("missing shared object"))?;
            for target in state.files.values().filter(|f| {
                f.delete
                    .iter()
                    .chain(
                        state
                            .additional_positions
                            .get(&f.path)
                            .into_iter()
                            .flatten(),
                    )
                    .any(|other| other.path == d.path)
            }) {
                let mask = masks
                    .get(&target.path)
                    .ok_or_raise(|| EngineError::new("missing shared target"))?;
                ensure!(
                    target.sequence <= d.sequence && mask.max().is_none_or(|p| p < target.count),
                    EngineError::new("invalid shared mask")
                );
            }
        }
    }
    Ok(deleted)
}

fn delete_directory(s: &State) -> usize {
    let target_index: usize = s
        .files
        .values()
        .filter_map(|f| f.delete.as_ref())
        .map(|d| d.path.len() + 192)
        .sum();
    let mut paths = std::collections::BTreeSet::new();
    for f in s.files.values() {
        for d in f
            .delete
            .iter()
            .chain(s.additional_positions.get(&f.path).into_iter().flatten())
        {
            paths.insert(d.path.as_str());
        }
    }
    let object_index: usize = paths.into_iter().map(|p| p.len() + 128).sum();
    target_index + object_index
}

// Directory, decoded cache and working clones stay live across GETs.
// Drop the cache before encoding the merged vectors and retry body.
// New positions and paths are bounded by the index and table descriptors.
pub(crate) fn delete_peak(s: &State, index: usize) -> Result<usize> {
    if s.files.is_empty() || index == 0 {
        return Ok(0);
    }
    let (masks, read) = postberg_iceberg::delete_footprint(s).map_err(from_exn)?;
    // v2 repeats the entire target path for every position. v3 stores
    // each path once, plus a bitmap bounded by the old mask and new keys.
    let rewrite = if s.version == 2 {
        postberg_iceberg::MASK_LIMIT
    } else {
        (masks + index + Coordinator::resident_bytes(s)).min(postberg_iceberg::MASK_LIMIT)
    };
    Ok((delete_directory(s) + 6 * masks + read).max(8 * rewrite))
}

pub(crate) fn write_deletes(
    store: &dyn Store,
    s: &mut State,
    mut changes: BTreeMap<u32, Roaring64Bitmap>,
    budget: &Credits,
) -> Result<()> {
    if changes.is_empty() {
        return Ok(());
    }
    let mut vectors = Vectors::new();

    // Legacy position descriptors remain applicable to every original
    // target while any untouched file keeps the shared object reachable.
    let mut keep = std::collections::BTreeSet::new();
    if s.version == 2 {
        for (_, f) in s.files.iter().filter(|(id, _)| !changes.contains_key(id)) {
            for d in f
                .delete
                .iter()
                .chain(s.additional_positions.get(&f.path).into_iter().flatten())
            {
                keep.insert(d.path.clone());
            }
        }
    }
    let targets: Vec<_> = s
        .files
        .iter()
        .filter(|(id, _)| changes.contains_key(id))
        .collect();
    let mut cache = DeleteCache {
        prepaid: Some(budget.bytes()),
        ..Default::default()
    };
    let mut footprint = 0;
    for (id, file) in targets {
        let mut delta = changes.remove(id).unwrap_or_default();
        delta |= cache.mask(store, s, file)?;
        if !delta.is_empty() {
            footprint += delta.serialized_size() + file.path.len() + 128;
            if s.version == 2 {
                footprint += delta.len() as usize * (file.path.len() + 48);
            }
            ensure!(
                footprint <= postberg_iceberg::MASK_LIMIT && 8 * footprint <= budget.bytes(),
                EngineError::new("delete transition capacity exceeded")
            );
            vectors.insert(file.path.clone(), delta);
        }
    }
    drop(cache);
    ensure!(
        changes.is_empty(),
        EngineError::new("missing delete target")
    );
    if vectors.is_empty() {
        return Ok(());
    }
    let (data, ext) = if s.version == 3 {
        (write_puffin(&vectors).map_err(from_exn)?, "puffin")
    } else {
        (position_deletes(&vectors).map_err(from_exn)?, "parquet")
    };
    let prefix = s
        .staging_id
        .as_deref()
        .map(|id| format!("postberg/{id}-"))
        .unwrap_or_default();
    let path = format!("{}/data/{prefix}dv-{}.{ext}", store.root(), Uuid::new_v4());
    let size = data.len() as u64;
    let mut offsets = BTreeMap::new();
    if s.version == 3 {
        for blob in puffin_blobs(&data).map_err(from_exn)? {
            offsets.insert(
                blob.properties["referenced-data-file"].clone(),
                (blob.offset, blob.length),
            );
        }
    }
    store.put(&path, data).map_err(from_exn)?;
    let total = vectors.values().map(|v| v.len()).sum();
    for (&id, f) in &mut s.files {
        if let Some(dv) = vectors.get(&f.path) {
            let mut retained = s.additional_positions.remove(&f.path).unwrap_or_default();
            retained.extend(f.delete.take());
            retained.retain(|d| keep.contains(&d.path));
            s.stats
                .entry(id)
                .or_default()
                .set_mask(dv, 1 + u32::try_from(retained.len()).map_err(failure)?);
            let (offset, length) = offsets.get(&f.path).copied().unwrap_or_default();
            retained.push(DeleteFile {
                path: path.clone(),
                size,
                offset,
                length,
                count: if s.version == 3 { dv.len() } else { total },
                snapshot: s.id,
                sequence: s.sequence,
                file_sequence_number: Some(s.sequence),
            });
            // Raw recovery orders position descriptors by exact URI.
            retained.sort_by(|l, r| l.path.cmp(&r.path));
            f.delete = Some(retained.remove(0));
            if !retained.is_empty() {
                s.additional_positions.insert(f.path.clone(), retained);
            }
        }
    }
    Ok(())
}
pub(crate) fn variant_field_ids(schema: &serde_json::Value) -> std::collections::BTreeSet<i32> {
    schema["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|f| {
            let is_variant = f["type"].as_str() == Some("variant");
            let id = f["id"].as_i64().and_then(|v| i32::try_from(v).ok())?;
            is_variant.then_some(id)
        })
        .collect()
}

pub(crate) fn write_data(
    store: &dyn Store,
    rel: &Relation,
    rows: &[PgTuple],
    keys: &[EncodedPk],
    lineage: Option<&[[i64; 2]]>,
    lease: Option<&str>,
    variant_fields: &std::collections::BTreeSet<i32>,
) -> Result<DataFile> {
    ensure!(
        keys.is_sorted() && keys.len() <= u32::MAX as usize,
        EngineError::new("invalid file order or length")
    );
    let data = encode_data(rel, rows, keys, lineage, variant_fields)?;
    put_data(store, rows.len(), data, lease)
}
pub(crate) fn encode_data(
    rel: &Relation,
    rows: &[PgTuple],
    keys: &[EncodedPk],
    lineage: Option<&[[i64; 2]]>,
    variant_fields: &std::collections::BTreeSet<i32>,
) -> Result<Vec<u8>> {
    let mut batch = rel
        .batch_with_variant_fields(rows, variant_fields)
        .map_err(from_exn)?;
    if let Some(values) = lineage {
        batch = with_lineage(batch, values)?;
    }
    sorted_parquet(&batch, keys).map_err(from_exn)
}
pub(crate) fn put_data(
    store: &dyn Store,
    count: usize,
    data: Vec<u8>,
    lease: Option<&str>,
) -> Result<DataFile> {
    let path = format!(
        "{}/data/{}-{}.parquet",
        store.root(),
        lease.map_or_else(|| "local".to_string(), |id| format!("postberg/{id}")),
        Uuid::new_v4()
    );
    let size = data.len() as u64;
    store.put(&path, data).map_err(from_exn)?;
    Ok(DataFile {
        path,
        size,
        count: count as u64,
        delete: None,
        snapshot: 0,
        sequence: 0,
        file_sequence_number: None,
        first_row: None,
        lsn: 0,
    })
}
pub(crate) fn attach(s: &mut State, mut file: DataFile, lsn: u64) -> Result<u32> {
    s.next_file = s
        .next_file
        .checked_add(1)
        .ok_or_raise(|| EngineError::new("file id overflow"))?;
    file.snapshot = s.id;
    file.sequence = s.sequence;
    file.file_sequence_number = Some(s.sequence);
    file.first_row = (s.version == 3).then_some(s.next_row);
    file.lsn = lsn;
    s.next_row = s
        .next_row
        .checked_add(file.count)
        .ok_or_raise(|| EngineError::new("row ID overflow"))?;
    s.files.insert(s.next_file, file);
    Ok(s.next_file)
}
// Spool large immutable objects by bounded range reads. Parquet seeks
// against the private file, never an in-memory copy of the entire object.
type Batches = Box<dyn Iterator<Item = std::result::Result<RecordBatch, arrow_schema::ArrowError>>>;
fn batches(store: &dyn Store, file: &DataFile, dir: Option<&std::path::Path>) -> Result<Batches> {
    if file.size <= if dir.is_some() { 256 << 10 } else { 16 << 20 } {
        let bytes = store
            .get_bounded(&file.path, file.size.try_into().map_err(failure)?)
            .map_err(from_exn)?;
        ensure!(
            bytes.len() as u64 == file.size,
            EngineError::new("data length mismatch")
        );
        return Ok(Box::new(
            postberg_iceberg::parquet_batches(bytes).map_err(from_exn)?,
        ));
    }
    let spool = spool_object(store, &file.path, file.size, dir)?;
    Ok(Box::new(
        postberg_iceberg::admitted_batches(spool, 512 << 20).map_err(from_exn)?,
    ))
}
fn spool_object(
    store: &dyn Store,
    path: &str,
    size: u64,
    dir: Option<&std::path::Path>,
) -> Result<std::fs::File> {
    use std::io::Write;
    let mut spool = if let Some(d) = dir {
        tempfile::tempfile_in(d).map_err(failure)?
    } else {
        tempfile::tempfile().map_err(failure)?
    };
    let length = usize::try_from(size).map_err(failure)?;
    for offset in (0..length).step_by(256 << 10) {
        let n = (length - offset).min(256 << 10);
        let data = store.range(path, offset, n, size).map_err(from_exn)?;
        ensure!(data.len() == n, EngineError::new("short input range"));
        spool.write_all(&data).map_err(failure)?;
    }
    Ok(spool)
}

// One sparse, disk-backed bitset for the selected files. A single cached
// block bounds memory for arbitrarily sparse targets and arbitrary order.
struct DiskMask {
    disk: std::fs::File,
    page: Vec<u8>,
    block: Option<u64>,
    dirty: bool,
}
impl DiskMask {
    fn bit(&mut self, position: u64, set: bool) -> Result<bool> {
        use std::io::Read;
        use std::io::Seek;
        use std::io::SeekFrom;
        use std::io::Write;
        let size = self.page.len() as u64;
        let byte = position / 8;
        let block = byte / size;
        if self.block != Some(block) {
            if let Some(old) = self.block
                && self.dirty
            {
                self.disk
                    .seek(SeekFrom::Start(old * size))
                    .map_err(failure)?;
                self.disk.write_all(&self.page).map_err(failure)?;
            }
            self.disk
                .seek(SeekFrom::Start(block * size))
                .map_err(failure)?;
            self.disk.read_exact(&mut self.page).map_err(failure)?;
            self.block = Some(block);
            self.dirty = false;
        }
        let slot = &mut self.page[(byte % size) as usize];
        let mask = 1 << (position % 8);
        let deleted = *slot & mask != 0;
        if set && !deleted {
            *slot |= mask;
            self.dirty = true;
        }
        Ok(deleted)
    }

    fn build(store: &dyn Store, s: &State, dir: &std::path::Path, memory: usize) -> Result<Self> {
        let mut groups = BTreeMap::<&str, BTreeMap<&str, (_, _, _)>>::new();
        let mut start = 0u64;
        let mut room = memory / 8;
        for f in s.files.values() {
            for d in f
                .delete
                .iter()
                .chain(s.additional_positions.get(&f.path).into_iter().flatten())
            {
                room = room.checked_sub(512).ok_or_else(|| failure(CAPACITY))?;
                ensure!(
                    d.sequence >= f.sequence
                        && groups
                            .entry(&d.path)
                            .or_default()
                            .insert(&f.path, (start, f.count, d))
                            .is_none(),
                    EngineError::new("invalid shared deletes")
                );
            }
            start = start
                .checked_add(f.count)
                .ok_or_raise(|| EngineError::new("mask overflow"))?;
        }
        let disk = tempfile::tempfile_in(dir).map_err(failure)?;
        let block = 8192;
        disk.set_len(start.div_ceil(8 * block) * block)
            .map_err(failure)?;
        let mut out = Self {
            disk,
            page: vec![0; block as usize],
            block: None,
            dirty: false,
        };
        for (path, targets) in groups {
            let d = targets.first_key_value().unwrap().1.2;
            let mut file = spool_object(store, path, d.size, Some(dir))?;
            let mut mark = |base: u64, rows: u64, pos: u64| -> Result<()> {
                ensure!(pos < rows, EngineError::new("position outside target"));
                out.bit(base + pos, true)?;
                Ok(())
            };
            if d.length == 0 {
                let mut count = 0;
                let mut seen = std::collections::BTreeSet::new();
                for batch in postberg_iceberg::admitted_batches(file, memory).map_err(from_exn)? {
                    postberg_iceberg::visit_positions(&batch.map_err(failure)?, |target, pos| {
                        count += 1;
                        if let Some((name, &(base, rows, _))) = targets.get_key_value(target) {
                            seen.insert(*name);
                            mark(base, rows, pos).map_err(to_iceberg)?;
                        }
                        Ok(())
                    })
                    .map_err(from_exn)?;
                }
                ensure!(
                    seen.len() == targets.len()
                        && targets.values().all(|(_, _, other)| other.length == 0
                            && other.count == count
                            && other.size == d.size),
                    EngineError::new("invalid position delete directory")
                );
            } else {
                ensure!(s.version == 3, EngineError::new("v2 DV"));
                let blobs = postberg_iceberg::spooled_blobs(&mut file, memory).map_err(from_exn)?;
                for (target, (base, rows, descriptor)) in targets {
                    ensure!(
                        descriptor.size == d.size,
                        EngineError::new("Puffin size mismatch")
                    );
                    postberg_iceberg::stream_vector(&mut file, &blobs, descriptor, target, |pos| {
                        mark(base, rows, pos.into()).map_err(to_iceberg)
                    })
                    .map_err(from_exn)?;
                }
            }
        }
        Ok(out)
    }
}

pub(crate) fn scan(
    store: &dyn Store,
    s: &State,
    rel: &Relation,
    visit: impl FnMut(EncodedPk, PgTuple, RowLocation, [i64; 2]) -> Result<()>,
) -> Result<()> {
    scan_in(store, s, rel, None, visit)
}
pub(crate) fn scan_in(
    store: &dyn Store,
    s: &State,
    rel: &Relation,
    dir: Option<&std::path::Path>,
    visit: impl FnMut(EncodedPk, PgTuple, RowLocation, [i64; 2]) -> Result<()>,
) -> Result<()> {
    scan_budgeted(store, s, rel, dir, None, visit)
}

pub(crate) fn scan_budgeted(
    store: &dyn Store,
    s: &State,
    rel: &Relation,
    dir: Option<&std::path::Path>,
    budget: Option<usize>,
    mut visit: impl FnMut(EncodedPk, PgTuple, RowLocation, [i64; 2]) -> Result<()>,
) -> Result<()> {
    let mut cache = DeleteCache::default();
    let mut disk = if let Some(memory) = budget {
        Some(DiskMask::build(
            store,
            s,
            dir.ok_or_raise(|| EngineError::new("missing mask spool"))?,
            memory,
        )?)
    } else {
        None
    };
    let mut start = 0;
    for (&file_id, file) in &s.files {
        if let Some(mask) = &mut disk
            && s.stats
                .get(&file_id)
                .is_some_and(|st| st.deleted == file.count)
        {
            // Validate against the physical delete stream before skipping
            // even a completely masked jumbo page.
            for pos in 0..file.count {
                ensure!(
                    mask.bit(start + pos, false)?,
                    EngineError::new("incomplete full mask")
                );
            }
            start += file.count;
            continue;
        }
        let dv = if disk.is_none() {
            cache.mask(store, s, file)?
        } else {
            Default::default()
        };
        let mut pos = 0u64;
        let input: Batches = if let Some(memory) = budget {
            let spool = spool_object(store, &file.path, file.size, dir)?;
            Box::new(postberg_iceberg::admitted_batches(spool, memory).map_err(from_exn)?)
        } else {
            batches(store, file, dir)?
        };
        for batch in input {
            let batch = batch.map_err(failure)?;
            for i in 0..batch.num_rows() {
                ensure!(pos < file.count, EngineError::new("unexpected file length"));
                let masked = if let Some(mask) = &mut disk {
                    mask.bit(start + pos, false)?
                } else {
                    dv.contains(pos)
                };
                if !masked {
                    let row = rel.row(&batch, i).map_err(from_exn)?;
                    visit(
                        key(rel, &row)?,
                        row,
                        RowLocation {
                            file_id,
                            row_pos: pos.try_into().map_err(failure)?,
                            commit_lsn: file.lsn,
                        },
                        lineage(&batch, i, file, pos)?,
                    )?;
                }
                pos += 1;
            }
        }
        ensure!(
            pos == file.count,
            EngineError::new("unexpected file length")
        );
        start += file.count;
    }
    Ok(())
}

pub(crate) fn effective_mask_digests(
    store: &dyn Store,
    s: &State,
    dir: &std::path::Path,
    memory: usize,
) -> Result<BTreeMap<String, checkpoint::Hash>> {
    use sha2::Digest;

    let mut disk = DiskMask::build(store, s, dir, memory)?;
    let mut start = 0u64;
    let mut out = BTreeMap::new();
    for file in s.files.values() {
        let mut hasher = sha2::Sha256::new();
        let has_deletes = file.delete.is_some()
            || s.additional_positions
                .get(&file.path)
                .is_some_and(|extra| !extra.is_empty());
        if has_deletes {
            for pos in 0..file.count {
                if disk.bit(start + pos, false)? {
                    hasher.update(pos.to_le_bytes());
                }
            }
        }
        out.insert(file.path.clone(), hasher.finalize().into());
        start += file.count;
    }
    Ok(out)
}

pub(crate) fn rebuild(
    index: &dyn PkIndex,
    store: &dyn Store,
    s: &State,
    rel: &Relation,
    dir: Option<&std::path::Path>,
) -> Result<()> {
    index
        .rebuild(rel.id, cursor(s), &mut |emit| {
            scan_in(store, s, rel, dir, |pk, _, loc, _| {
                emit(pk, loc).map_err(from_exn)
            })
            .map_err(to_index)
        })
        .map_err(from_exn)
}
fn applicable_deletes<'a>(state: &'a State, file: &'a DataFile) -> Vec<(&'a str, usize, usize)> {
    let mut out: Vec<_> = file
        .delete
        .iter()
        .chain(
            state
                .additional_positions
                .get(&file.path)
                .into_iter()
                .flatten(),
        )
        .map(|d| (d.path.as_str(), d.offset, d.length))
        .collect();
    out.sort_unstable();
    out
}

pub(crate) enum RepairPlan {
    Incremental(Vec<IndexOp>),
    RebuildRequired,
}

/// Catch up an older checkpoint by diffing immutable file dictionaries. Deletes
/// come first so that re-inserts and PK moves in the same interval win. Missing
/// history, non-monotonic delete masks, replaced inputs, or incremental deltas
/// exceeding the bounded op buffer require streaming rebuild from the live set.
pub(crate) fn repair(
    store: &dyn Store,
    head: &State,
    rel: &Relation,
    previous: Option<&State>,
    dir: Option<&std::path::Path>,
) -> Result<RepairPlan> {
    let Some(old) = previous.filter(|old| {
        old.sequence < head.sequence && old.files.keys().all(|id| head.files.contains_key(id))
    }) else {
        return Ok(RepairPlan::RebuildRequired);
    };
    let mut ops = vec![];
    let mut added = head.clone();
    let mut cache = DeleteCache::default();
    let mut old_cache = DeleteCache::default();
    let mut budget = 32usize << 20;
    for (id, prior) in &old.files {
        let current = added
            .files
            .remove(id)
            .ok_or_raise(|| EngineError::new("missing file during repair"))?;
        if applicable_deletes(old, prior) == applicable_deletes(head, &current) {
            continue;
        }
        let new_mask = cache.mask(store, head, &current)?;
        let old_mask = old_cache.mask(store, old, prior)?;
        if !old_mask.is_subset(&new_mask) {
            return Ok(RepairPlan::RebuildRequired);
        }
        let delta = new_mask - old_mask;
        if delta.is_empty() {
            continue;
        }
        let mut pos = 0;
        for batch in batches(store, &current, dir)? {
            let batch = batch.map_err(failure)?;
            for i in 0..batch.num_rows() {
                if delta.contains(pos) {
                    let pk = key(rel, &rel.row(&batch, i).map_err(from_exn)?)?;
                    let Some(rem) = budget.checked_sub(128 + pk.0.len()) else {
                        return Ok(RepairPlan::RebuildRequired);
                    };
                    budget = rem;
                    ops.push(IndexOp::Delete(pk));
                }
                pos += 1;
            }
        }
        ensure!(
            pos == current.count,
            EngineError::new("invalid row count during repair")
        );
    }
    let mut exceeded = false;
    scan_in(store, &added, rel, dir, |pk, _, loc, _| {
        if let Some(rem) = budget.checked_sub(128 + pk.0.len()) {
            budget = rem;
            ops.push(IndexOp::Put(pk, loc));
        } else {
            exceeded = true;
        }
        Ok(())
    })?;
    if exceeded {
        return Ok(RepairPlan::RebuildRequired);
    }
    Ok(RepairPlan::Incremental(ops))
}

#[test]
fn physical_lineage_uses_unique_typed_ids() -> Result<()> {
    let file = DataFile {
        path: "f".into(),
        size: 0,
        count: 1,
        first_row: Some(100),
        snapshot: 1,
        sequence: 2,
        file_sequence_number: Some(2),
        lsn: 0,
        delete: None,
    };
    let batch = |ids: [i32; 2], wrong: bool| -> Result<RecordBatch> {
        let mut fields = vec![];
        let mut columns: Vec<arrow_array::ArrayRef> = vec![];
        for (i, id) in ids.into_iter().enumerate() {
            let array: arrow_array::ArrayRef = if wrong {
                Arc::new(arrow_array::Int32Array::from(vec![0]))
            } else {
                Arc::new(Int64Array::from(vec![12 + i as i64]))
            };
            fields.push(
                Field::new(format!("renamed_{i}"), array.data_type().clone(), true).with_metadata(
                    std::collections::HashMap::from([(
                        "PARQUET:field_id".to_string(),
                        id.to_string(),
                    )]),
                ),
            );
            columns.push(array);
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(failure)
    };
    let ids = [LINEAGE[1].1, LINEAGE[0].1];
    assert_eq!(lineage(&batch(ids, false)?, 0, &file, 0)?, [13, 12]);
    assert!(lineage(&batch(ids, true)?, 0, &file, 0).is_err());
    assert!(lineage(&batch([ids[0]; 2], false)?, 0, &file, 0).is_err());
    Ok(())
}

#[test]
fn position_cache_refuses_unadmitted_target_before_retention() -> Result<()> {
    let store = postberg_iceberg::MemoryStore::default();
    let vectors: Vectors = (0..512)
        .map(|i| {
            (
                format!("{}-{i:03}", "p".repeat(2048)),
                [0].into_iter().collect(),
            )
        })
        .collect();
    let path = vectors.keys().next().unwrap().clone();
    let data = position_deletes(&vectors).map_err(from_exn)?;
    let delete = DeleteFile {
        path: "memory://store/positions".into(),
        size: data.len() as u64,
        count: 512,
        offset: 0,
        length: 0,
        snapshot: 1,
        sequence: 1,
        file_sequence_number: Some(1),
    };
    store.put(&delete.path, data).map_err(from_exn)?;
    let mut cache = DeleteCache {
        bytes: postberg_iceberg::MASK_LIMIT - path.len(),
        ..Default::default()
    };
    let file = DataFile {
        path,
        count: 1,
        size: 1,
        first_row: None,
        snapshot: 1,
        sequence: 1,
        file_sequence_number: Some(1),
        lsn: 1,
        delete: Some(delete),
    };
    let err = cache.mask(&store, &State::default(), &file).unwrap_err();
    assert_eq!(err.to_string(), "delete cache exceeds capacity");
    assert!(cache.credits.is_empty() && cache.objects.is_empty());
    assert_eq!(cache.bytes, postberg_iceberg::MASK_LIMIT - file.path.len());
    Ok(())
}

#[test]
fn shared_puffin_get_and_footer_counts() -> Result<()> {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use postberg_iceberg::AwsCredentials;
    use postberg_iceberg::S3Session;
    use postberg_iceberg::S3Store;
    use postberg_pg::Column;
    use postberg_pg::PgValue;
    use tiny_http::Response;
    use tiny_http::Server;
    for large in [false, true] {
        let server = Arc::new(Server::http("127.0.0.1:0").unwrap());
        let store = S3Store::with_refresh(
            "s3://test/table",
            S3Session {
                endpoint: Some(format!("http://{}", server.server_addr())),
                region: "us-east-1".into(),
                credentials: AwsCredentials {
                    access_key_id: "a".into(),
                    secret_access_key: "s".into(),
                    session_token: None,
                    expiration_ms: None,
                },
            },
            || bail!(postberg_iceberg::IcebergError::new("unexpected refresh")),
        )
        .map_err(from_exn)?;
        let gets = Arc::new(AtomicUsize::new(0));
        let counter = gets.clone();
        let listener = server.clone();
        let worker = std::thread::spawn(move || {
            let mut objects = BTreeMap::<String, Vec<u8>>::new();
            while let Ok(mut req) = listener.recv() {
                let data = if req.method().as_str() == "PUT" {
                    let mut data = Vec::new();
                    req.as_reader().read_to_end(&mut data).unwrap();
                    objects.insert(req.url().into(), data);
                    vec![]
                } else {
                    if req.url().ends_with(".puffin") {
                        counter.fetch_add(1, Ordering::Relaxed);
                    }
                    objects[req.url()].clone()
                };
                req.respond(Response::from_data(data)).unwrap();
            }
        });
        let rel = Relation {
            id: 1,
            namespace: "public".into(),
            name: "test".into(),
            identity: b'd',
            columns: vec![Column {
                name: "id".into(),
                id: 1,
                oid: 25,
                typmod: -1,
                key: true,
                attnum: 0,
                initial_default: None,
            }],
            attnum_field_ids: Default::default(),
            relfilenode: None,
            pk_attnums: Vec::new(),
        };
        let mut s = State {
            version: 3,
            id: 2,
            sequence: 2,
            ..Default::default()
        };
        let mut vectors = Vectors::new();
        for i in 0..12 {
            let rows = [
                vec![PgValue::Text(format!("{i}-a"))],
                vec![PgValue::Text(format!("{i}-b"))],
            ];
            let keys = [key(&rel, &rows[0])?, key(&rel, &rows[1])?];
            let f = write_data(
                &store,
                &rel,
                &rows,
                &keys,
                None,
                None,
                &std::collections::BTreeSet::new(),
            )?;
            vectors.insert(f.path.clone(), [0].into_iter().collect());
            attach(&mut s, f, 10)?;
        }
        let mut data = write_puffin(&vectors).map_err(from_exn)?;
        if large {
            // Legal gap before the footer, beyond the S3 PUT cache.
            let n = data.len();
            let start = n
                - 16
                - u32::from_le_bytes(data[n - 12..n - 8].try_into().map_err(failure)?) as usize;
            data.splice(start..start, std::iter::repeat_n(0, 4 << 20));
        }
        let path = format!("{}/shared.puffin", store.root());
        for blob in puffin_blobs(&data).map_err(from_exn)? {
            let f = s
                .files
                .values_mut()
                .find(|f| f.path == blob.properties["referenced-data-file"])
                .unwrap();
            f.delete = Some(DeleteFile {
                path: path.clone(),
                size: data.len() as u64,
                offset: blob.offset,
                length: blob.length,
                count: 1,
                snapshot: 2,
                sequence: 2,
                file_sequence_number: Some(2),
            });
        }
        store.put(&path, data).map_err(from_exn)?;
        FOOTERS.set(0);
        let mut cache = DeleteCache::default();
        for f in s.files.values() {
            assert!(cache.mask(&store, &s, f)?.contains(0));
        }
        assert_eq!(FOOTERS.get(), 1);
        let mut live = 0;
        scan(&store, &s, &rel, |_, _, _, _| {
            live += 1;
            Ok(())
        })?;
        assert_eq!(live, 12);
        assert_eq!(FOOTERS.get(), 2);
        let changes = s
            .files
            .keys()
            .map(|id| (*id, [1].into_iter().collect()))
            .collect();
        let budget = Credits::reserve(delete_peak(&s, 12 * 800)?)?;
        write_deletes(&store, &mut s, changes, &budget)?;
        assert_eq!(FOOTERS.get(), 3);
        assert_eq!(gets.load(Ordering::Relaxed), if large { 3 } else { 0 });
        assert!(
            s.files
                .values()
                .all(|f| f.delete.as_ref().unwrap().count == 2)
        );
        server.unblock();
        worker.join().unwrap();
    }
    Ok(())
}
