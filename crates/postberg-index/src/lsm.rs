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
use std::collections::HashMap;
use std::fs::File;
use std::io::BufReader;
use std::io::BufWriter;
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::RwLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering as AtomicOrdering;

use exn::ResultExt;
use exn::ensure;

use crate::Cursor;
use crate::EncodedPk;
use crate::IndexBudget;
use crate::IndexError;
use crate::IndexMetrics;
use crate::IndexOp;
use crate::MAX_PK_LEN;
use crate::PkIndex;
use crate::Rebuild;
use crate::Result;
use crate::RowLocation;
use crate::StreamOps;
use crate::cache::IndexCache;
use crate::manifest::ManifestData;
use crate::manifest::TableManifest;
use crate::manifest::sweep_orphans;
use crate::manifest::sync_dir;
use crate::merge::LevelIter;
use crate::merge::MergeIter;
use crate::merge::RunSource;
use crate::sst::DEFAULT_BLOCK_BYTES;
use crate::sst::SstBuilder;
use crate::sst::SstFile;
use crate::sst::SstValue;
use crate::sst::hash_key;
use crate::sst::sst_path;

const L1_MAX_BYTES: u64 = 16 << 20;
const MAX_COMPACTION_STEPS_PER_WRITE: usize = 4;
const STREAM_MERGE_FAN_IN: usize = 8;

#[derive(Clone, Default)]
struct TableVersion {
    cursor: Cursor,
    generation: u64,
    /// `levels[0]` is L0 (oldest-to-newest, potentially overlapping).
    /// `levels[1..]` are L1+ (strictly non-overlapping, sorted ascending by `min_key`).
    levels: Vec<Vec<Arc<SstFile>>>,
}

impl TableVersion {
    fn get(&self, key: &[u8], key_hash: u64) -> Result<Option<RowLocation>> {
        if let Some(l0) = self.levels.first() {
            for sst in l0.iter().rev() {
                if let Some(v) = sst.get(key, key_hash)? {
                    return decode_row_value(v);
                }
            }
        }
        for level in self.levels.iter().skip(1) {
            let pos = level.partition_point(|sst| sst.min_key.as_ref() <= key);
            if pos > 0 {
                let sst = &level[pos - 1];
                if let Some(v) = sst.get(key, key_hash)? {
                    return decode_row_value(v);
                }
            }
        }
        Ok(None)
    }

    fn scan_iter(&self, fill_cache: bool) -> Result<MergeIter> {
        let mut sources = Vec::new();
        if let Some(l0) = self.levels.first() {
            for sst in l0.iter().rev() {
                sources.push(RunSource::Single(sst.iter(fill_cache)?));
            }
        }
        for level in self.levels.iter().skip(1) {
            if !level.is_empty() {
                sources.push(RunSource::Level(LevelIter::new(level.clone(), fill_cache)));
            }
        }
        MergeIter::new(sources, true)
    }

    fn to_manifest(&self) -> TableManifest {
        TableManifest {
            cursor: self.cursor,
            generation: self.generation,
            levels: self
                .levels
                .iter()
                .map(|lvl| lvl.iter().map(|s| s.id).collect())
                .collect(),
        }
    }

    fn trim_empty_levels(&mut self) {
        while self.levels.last().is_some_and(Vec::is_empty) {
            self.levels.pop();
        }
    }
}

#[derive(Clone, Default)]
struct Version {
    tables: BTreeMap<u32, TableVersion>,
}

impl Version {
    fn to_manifest(&self, next_sst_id: u64) -> ManifestData {
        ManifestData {
            next_sst_id,
            tables: self
                .tables
                .iter()
                .map(|(&id, tv)| (id, tv.to_manifest()))
                .collect(),
        }
    }
}

struct WriterState {
    next_sst_id: u64,
}

impl WriterState {
    fn alloc_sst_id(&mut self) -> u64 {
        let id = self.next_sst_id;
        self.next_sst_id = self.next_sst_id.saturating_add(1);
        id
    }
}

/// Drop guard that immediately schedules newly created SST files for deletion
/// if an operation fails before publishing the manifest.
struct StagedFiles {
    files: Vec<Arc<SstFile>>,
    committed: bool,
}

impl StagedFiles {
    fn new() -> Self {
        Self {
            files: Vec::new(),
            committed: false,
        }
    }

    fn push(&mut self, sst: Arc<SstFile>) {
        self.files.push(sst);
    }

    fn retire(&mut self, retired: Vec<Arc<SstFile>>) {
        if retired.is_empty() {
            return;
        }
        for sst in &retired {
            sst.mark_unlink_on_drop();
        }
        self.files.retain(|f| !retired.iter().any(|r| r.id == f.id));
        drop(retired);
    }

    fn commit(&mut self) {
        self.committed = true;
    }
}

impl Drop for StagedFiles {
    fn drop(&mut self) {
        if !self.committed {
            for sst in &self.files {
                sst.mark_unlink_on_drop();
            }
        }
    }
}

struct WriteBufferTracker<'a> {
    counter: &'a AtomicUsize,
    bytes: usize,
}

impl<'a> WriteBufferTracker<'a> {
    fn new(counter: &'a AtomicUsize) -> Self {
        Self { counter, bytes: 0 }
    }

    fn set(&mut self, new_bytes: usize) {
        if new_bytes >= self.bytes {
            self.counter
                .fetch_add(new_bytes - self.bytes, AtomicOrdering::AcqRel);
        } else {
            self.counter
                .fetch_sub(self.bytes - new_bytes, AtomicOrdering::AcqRel);
        }
        self.bytes = new_bytes;
    }
}

impl Drop for WriteBufferTracker<'_> {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.counter.fetch_sub(self.bytes, AtomicOrdering::AcqRel);
        }
    }
}

/// Dedicated WAL-less LSM primary-key index tuned for Postberg's checkpoint-bound batches.
///
/// Every `apply_batch` or `rebuild_if` streams directly into immutable CRC-verified SST files
/// with `datasketches` XOR8 / Bloom membership filters and commits atomically via `MANIFEST`
/// rename. Readers take lock-free `Arc` snapshots with strict single-generation consistency.
pub struct LsmPkIndex {
    dir: PathBuf,
    budget: IndexBudget,
    cache: Arc<IndexCache>,
    version: RwLock<Arc<Version>>,
    writer: Mutex<WriterState>,
    active_write_bytes: AtomicUsize,
    _lock: File,
}

impl LsmPkIndex {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_budget(path, IndexBudget::default())
    }

    pub fn open_with_budget(path: impl AsRef<Path>, budget: IndexBudget) -> Result<Self> {
        budget.validate()?;
        let dir = path.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir).or_raise(|| IndexError::new("create index directory"))?;
        let lock_path = dir.join("LOCK");
        let lock_file = File::options()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .or_raise(|| IndexError::new("open index lock file"))?;
        lock_file
            .try_lock()
            .or_raise(|| IndexError::new("acquire exclusive index lock"))?;

        let manifest = ManifestData::load(&dir)?;
        let cache_cap = usize::try_from(budget.cache_bytes).unwrap_or(usize::MAX);
        let cache = Arc::new(IndexCache::new(cache_cap));

        let mut loaded_ssts: HashMap<u64, Arc<SstFile>> = HashMap::new();
        let mut tables = BTreeMap::new();
        for (&table_id, table_manifest) in &manifest.tables {
            let mut levels = Vec::with_capacity(table_manifest.levels.len());
            for level_ids in &table_manifest.levels {
                let mut level = Vec::with_capacity(level_ids.len());
                for &sst_id in level_ids {
                    let sst = if let Some(existing) = loaded_ssts.get(&sst_id) {
                        existing.clone()
                    } else {
                        let opened = SstFile::open(sst_id, sst_path(&dir, sst_id), cache.clone())?;
                        loaded_ssts.insert(sst_id, opened.clone());
                        opened
                    };
                    level.push(sst);
                }
                levels.push(level);
            }
            let mut tv = TableVersion {
                cursor: table_manifest.cursor,
                generation: table_manifest.generation,
                levels,
            };
            tv.trim_empty_levels();
            tables.insert(table_id, tv);
        }

        let live_ids = manifest.referenced_sst_ids();
        let _ = sweep_orphans(&dir, &live_ids)?;

        Ok(Self {
            dir,
            budget,
            cache,
            version: RwLock::new(Arc::new(Version { tables })),
            writer: Mutex::new(WriterState {
                next_sst_id: manifest.next_sst_id,
            }),
            active_write_bytes: AtomicUsize::new(0),
            _lock: lock_file,
        })
    }

    pub fn budget(&self) -> IndexBudget {
        self.budget
    }

    /// Exact live memory and storage footprint of this index instance.
    pub fn metrics(&self) -> IndexMetrics {
        let ver = self.snapshot();
        let cache_stats = self.cache.stats();
        let mut sst_metadata_bytes = 0usize;
        let mut sst_count = 0usize;
        let mut l0_count = 0usize;
        let mut total_sst_bytes = 0u64;
        for tv in ver.tables.values() {
            if let Some(l0) = tv.levels.first() {
                l0_count += l0.len();
            }
            for level in &tv.levels {
                for sst in level {
                    sst_count += 1;
                    sst_metadata_bytes =
                        sst_metadata_bytes.saturating_add(sst.metadata_memory_bytes());
                    total_sst_bytes = total_sst_bytes.saturating_add(sst.file_size);
                }
            }
        }
        IndexMetrics {
            cache_capacity_bytes: self.cache.capacity_bytes(),
            cache_data_block_bytes: cache_stats.data_block_bytes,
            cache_filter_bytes: cache_stats.filter_bytes,
            cache_index_bytes: cache_stats.index_bytes,
            sst_metadata_bytes,
            write_buffer_bytes: self.active_write_bytes.load(AtomicOrdering::Acquire),
            sst_count,
            l0_count,
            total_sst_bytes,
        }
    }

    /// Current live write-buffer staging bytes (always `<= budget.write_buffer_bytes`).
    pub fn write_buffer_size(&self) -> u64 {
        self.active_write_bytes.load(AtomicOrdering::Acquire) as u64
    }

    fn snapshot(&self) -> Arc<Version> {
        self.version.read().unwrap().clone()
    }

    fn l0_compact_trigger(&self) -> usize {
        (self.budget.l0_stall / 2).clamp(4, 8)
    }

    fn max_sst_entries(&self) -> u64 {
        (self.budget.write_buffer_bytes / 64).clamp(4096, 131_072)
    }

    fn rebuild_chunk_bytes(&self) -> usize {
        usize::try_from((self.budget.write_buffer_bytes / 2).clamp(256 << 10, 16 << 20))
            .unwrap_or(16 << 20)
    }

    fn publish_version(
        &self,
        writer: &mut WriterState,
        new_version: Version,
        staged: &mut StagedFiles,
        obsolete: Vec<Arc<SstFile>>,
    ) -> Result<()> {
        if !staged.files.is_empty() {
            sync_dir(&self.dir)?;
        }
        let manifest = new_version.to_manifest(writer.next_sst_id);
        manifest.store_atomic(&self.dir)?;
        staged.commit();
        *self.version.write().unwrap() = Arc::new(new_version);
        for sst in obsolete {
            sst.mark_unlink_on_drop();
        }
        Ok(())
    }

    fn maybe_compact(&self, writer: &mut WriterState, table: u32) -> Result<()> {
        let trigger = self.l0_compact_trigger();
        for _ in 0..MAX_COMPACTION_STEPS_PER_WRITE {
            let current = self.snapshot();
            let Some(tv) = current.tables.get(&table) else {
                return Ok(());
            };
            if tv.levels.first().is_some_and(|l0| l0.len() >= trigger) {
                self.compact_l0_to_l1(writer, table)?;
                continue;
            }
            if let Some(level_idx) = pick_overflow_level(tv) {
                self.compact_level_to_next(writer, table, level_idx)?;
                continue;
            }
            break;
        }
        Ok(())
    }

    fn compact_l0_to_l1(&self, writer: &mut WriterState, table: u32) -> Result<()> {
        let current = self.snapshot();
        let Some(tv) = current.tables.get(&table) else {
            return Ok(());
        };
        let Some(l0) = tv.levels.first() else {
            return Ok(());
        };
        if l0.is_empty() {
            return Ok(());
        }
        let l0_min = l0.iter().map(|s| s.min_key.as_ref()).min().unwrap();
        let l0_max = l0.iter().map(|s| s.max_key.as_ref()).max().unwrap();
        let mut union_min = l0_min;
        let mut union_max = l0_max;

        let l1 = tv.levels.get(1).map(Vec::as_slice).unwrap_or(&[]);
        let mut l1_overlap = Vec::new();
        let mut l1_keep = Vec::new();
        for sst in l1 {
            if sst.overlaps(l0_min, l0_max) {
                if sst.min_key.as_ref() < union_min {
                    union_min = sst.min_key.as_ref();
                }
                if sst.max_key.as_ref() > union_max {
                    union_max = sst.max_key.as_ref();
                }
                l1_overlap.push(sst.clone());
            } else {
                l1_keep.push(sst.clone());
            }
        }
        let is_bottom = !has_deeper_overlap(&tv.levels, 2, union_min, union_max);

        let mut sources = Vec::with_capacity(l0.len() + 1);
        for sst in l0.iter().rev() {
            sources.push(RunSource::Single(sst.iter(false)?));
        }
        if !l1_overlap.is_empty() {
            sources.push(RunSource::Level(LevelIter::new(l1_overlap.clone(), false)));
        }

        let mut staged = StagedFiles::new();
        let mut new_l1 = self.write_merged_level(
            writer,
            MergeIter::new(sources, is_bottom)?,
            level_target_file_bytes(1),
            true,
            &mut staged,
        )?;

        let mut new_version = (*current).clone();
        let new_tv = new_version.tables.get_mut(&table).unwrap();
        if new_tv.levels.len() < 2 {
            new_tv.levels.resize_with(2, Vec::new);
        }
        new_tv.levels[0].clear();
        l1_keep.append(&mut new_l1);
        l1_keep.sort_by(|a, b| a.min_key.cmp(&b.min_key));
        new_tv.levels[1] = l1_keep;
        new_tv.trim_empty_levels();

        let mut obsolete = Vec::with_capacity(l0.len() + l1_overlap.len());
        obsolete.extend(l0.iter().cloned());
        obsolete.extend(l1_overlap);
        self.publish_version(writer, new_version, &mut staged, obsolete)
    }

    fn compact_level_to_next(
        &self,
        writer: &mut WriterState,
        table: u32,
        level_idx: usize,
    ) -> Result<()> {
        let current = self.snapshot();
        let Some(tv) = current.tables.get(&table) else {
            return Ok(());
        };
        let src_level = &tv.levels[level_idx];
        if src_level.is_empty() {
            return Ok(());
        }
        let next_idx = level_idx + 1;
        let dst_level = tv.levels.get(next_idx).map(Vec::as_slice).unwrap_or(&[]);

        // Choose the source SST with the fewest overlapping files in the target level.
        let (pick_pos, _) = src_level
            .iter()
            .enumerate()
            .min_by_key(|(_, s)| {
                let overlap_count = dst_level
                    .iter()
                    .filter(|d| d.overlaps(&s.min_key, &s.max_key))
                    .count();
                (overlap_count, s.id)
            })
            .unwrap();
        let picked = src_level[pick_pos].clone();

        let mut union_min = picked.min_key.as_ref();
        let mut union_max = picked.max_key.as_ref();
        let mut dst_overlap = Vec::new();
        let mut dst_keep = Vec::new();
        for sst in dst_level {
            if sst.overlaps(&picked.min_key, &picked.max_key) {
                if sst.min_key.as_ref() < union_min {
                    union_min = sst.min_key.as_ref();
                }
                if sst.max_key.as_ref() > union_max {
                    union_max = sst.max_key.as_ref();
                }
                dst_overlap.push(sst.clone());
            } else {
                dst_keep.push(sst.clone());
            }
        }
        let is_bottom = !has_deeper_overlap(&tv.levels, next_idx + 1, union_min, union_max);

        let mut staged = StagedFiles::new();
        let mut sources = Vec::with_capacity(2);
        sources.push(RunSource::Single(picked.iter(false)?));
        if !dst_overlap.is_empty() {
            sources.push(RunSource::Level(LevelIter::new(dst_overlap.clone(), false)));
        }

        let mut new_dst = self.write_merged_level(
            writer,
            MergeIter::new(sources, is_bottom)?,
            level_target_file_bytes(next_idx),
            true,
            &mut staged,
        )?;

        let mut new_version = (*current).clone();
        let new_tv = new_version.tables.get_mut(&table).unwrap();
        if new_tv.levels.len() <= next_idx {
            new_tv.levels.resize_with(next_idx + 1, Vec::new);
        }
        new_tv.levels[level_idx].remove(pick_pos);
        dst_keep.append(&mut new_dst);
        dst_keep.sort_by(|a, b| a.min_key.cmp(&b.min_key));
        new_tv.levels[next_idx] = dst_keep;
        new_tv.trim_empty_levels();

        let mut obsolete = Vec::with_capacity(1 + dst_overlap.len());
        obsolete.push(picked);
        obsolete.extend(dst_overlap);
        self.publish_version(writer, new_version, &mut staged, obsolete)
    }

    fn write_merged_level(
        &self,
        writer: &mut WriterState,
        iter: MergeIter,
        target_file_bytes: u64,
        sync: bool,
        staged: &mut StagedFiles,
    ) -> Result<Vec<Arc<SstFile>>> {
        let max_entries = self.max_sst_entries();
        let mut out = Vec::new();
        let mut builder: Option<SstBuilder> = None;

        for item in iter {
            let entry = item?;
            let val_slice = match &entry.value {
                SstValue::Value(v) => Some(v.as_slice()),
                SstValue::Tombstone => None,
            };
            let b = match &mut builder {
                Some(b) => b,
                None => {
                    let id = writer.alloc_sst_id();
                    builder.insert(SstBuilder::create(
                        id,
                        &self.dir,
                        sync,
                        DEFAULT_BLOCK_BYTES,
                    )?)
                }
            };
            b.add(&entry.key, val_slice)?;
            if b.estimated_file_bytes() >= target_file_bytes || b.entry_count() >= max_entries {
                let finished = builder.take().unwrap().finish(self.cache.clone())?;
                staged.push(finished.clone());
                out.push(finished);
            }
        }
        if let Some(b) = builder.take() {
            let finished = b.finish(self.cache.clone())?;
            staged.push(finished.clone());
            out.push(finished);
        }
        Ok(out)
    }

    fn merge_runs(
        &self,
        writer: &mut WriterState,
        runs: Vec<Arc<SstFile>>,
        drop_tombstones: bool,
        allow_disjoint_fast_path: bool,
        staged: &mut StagedFiles,
    ) -> Result<Vec<Arc<SstFile>>> {
        if runs.is_empty() {
            return Ok(Vec::new());
        }
        let disjoint = runs
            .windows(2)
            .all(|w| w[0].max_key.as_ref() < w[1].min_key.as_ref());
        if disjoint && allow_disjoint_fast_path {
            return Ok(runs);
        }
        let sources = runs
            .iter()
            .rev()
            .map(|sst| Ok(RunSource::Single(sst.iter(false)?)))
            .collect::<Result<Vec<_>>>()?;
        let merged = self.write_merged_level(
            writer,
            MergeIter::new(sources, drop_tombstones)?,
            level_target_file_bytes(1),
            true,
            staged,
        )?;
        staged.retire(runs);
        Ok(merged)
    }

    fn merge_run_groups(
        &self,
        writer: &mut WriterState,
        groups: Vec<Vec<Arc<SstFile>>>,
        drop_tombstones: bool,
        sync: bool,
        staged: &mut StagedFiles,
    ) -> Result<Vec<Arc<SstFile>>> {
        let mut sources = Vec::with_capacity(groups.len());
        for group in groups.iter().rev() {
            if !group.is_empty() {
                sources.push(RunSource::Level(LevelIter::new(group.clone(), false)));
            }
        }
        if sources.is_empty() {
            return Ok(Vec::new());
        }
        let merged = self.write_merged_level(
            writer,
            MergeIter::new(sources, drop_tombstones)?,
            level_target_file_bytes(1),
            sync,
            staged,
        )?;
        staged.retire(groups.into_iter().flatten().collect());
        Ok(merged)
    }

    fn push_stream_run(
        &self,
        writer: &mut WriterState,
        runs: &mut Vec<(u8, Vec<Arc<SstFile>>)>,
        group: Vec<Arc<SstFile>>,
        staged: &mut StagedFiles,
    ) -> Result<()> {
        if group.is_empty() {
            return Ok(());
        }
        runs.push((0, group));
        while let Some(&(top_tier, _)) = runs.last() {
            let same_tier = runs
                .iter()
                .rev()
                .take_while(|(t, _)| *t == top_tier)
                .count();
            if same_tier < STREAM_MERGE_FAN_IN {
                break;
            }
            let split_at = runs.len() - STREAM_MERGE_FAN_IN;
            let to_merge: Vec<Vec<Arc<SstFile>>> = runs.drain(split_at..).map(|(_, g)| g).collect();
            let merged = self.merge_run_groups(writer, to_merge, false, false, staged)?;
            if !merged.is_empty() {
                runs.push((top_tier.saturating_add(1), merged));
            }
        }
        Ok(())
    }

    fn flush_sorted_iter<'a>(
        &self,
        writer: &mut WriterState,
        entries: impl Iterator<Item = (&'a [u8], Option<RowLocation>)>,
        sync: bool,
        staged: &mut StagedFiles,
    ) -> Result<Vec<Arc<SstFile>>> {
        let max_entries = self.max_sst_entries();
        let target_bytes = level_target_file_bytes(1);
        let mut out = Vec::new();
        let mut builder: Option<SstBuilder> = None;
        for (k, loc) in entries {
            let encoded = loc.map(RowLocation::encode);
            let b = match &mut builder {
                Some(b) => b,
                None => {
                    let id = writer.alloc_sst_id();
                    builder.insert(SstBuilder::create(
                        id,
                        &self.dir,
                        sync,
                        DEFAULT_BLOCK_BYTES,
                    )?)
                }
            };
            b.add(k, encoded.as_ref().map(|b| &b[..]))?;
            if b.estimated_file_bytes() >= target_bytes || b.entry_count() >= max_entries {
                let finished = builder.take().unwrap().finish(self.cache.clone())?;
                staged.push(finished.clone());
                out.push(finished);
            }
        }
        if let Some(b) = builder.take() {
            let finished = b.finish(self.cache.clone())?;
            staged.push(finished.clone());
            out.push(finished);
        }
        Ok(out)
    }

    fn flush_sorted_chunk(
        &self,
        writer: &mut WriterState,
        chunk: &BTreeMap<Vec<u8>, RowLocation>,
        staged: &mut StagedFiles,
    ) -> Result<Vec<Arc<SstFile>>> {
        self.flush_sorted_iter(
            writer,
            chunk.iter().map(|(k, v)| (k.as_slice(), Some(*v))),
            true,
            staged,
        )
    }

    /// A portable, consistent logical checkpoint (`PBI2`). No live WAL files exist or are copied.
    pub fn export(&self, path: &Path) -> Result<()> {
        let snap = self.snapshot();
        let mut tmp = tempfile::NamedTempFile::new_in(parent_dir(path))
            .or_raise(|| IndexError::new("create temporary checkpoint"))?;
        let write_error = || IndexError::new("write index checkpoint");
        let mut w = BufWriter::new(&mut tmp);
        w.write_all(b"PBI2").or_raise(write_error)?;

        // Section 1: per-table cursor metadata (4B table_id BE + 48B cursor).
        for (&table_id, tv) in &snap.tables {
            let key = table_id.to_be_bytes();
            w.write_all(&(key.len() as u16).to_be_bytes())
                .or_raise(write_error)?;
            w.write_all(&key).or_raise(write_error)?;
            w.write_all(&tv.cursor.lsn.to_be_bytes())
                .or_raise(write_error)?;
            w.write_all(&tv.cursor.snapshot.to_be_bytes())
                .or_raise(write_error)?;
            w.write_all(&tv.cursor.dictionary).or_raise(write_error)?;
        }
        w.write_all(&[0, 0]).or_raise(write_error)?;

        // Section 2: live rows per table (4B table_id BE || pk + 16B RowLocation).
        for (&table_id, tv) in &snap.tables {
            let prefix = table_id.to_be_bytes();
            for item in tv.scan_iter(false)? {
                let entry = item?;
                let SstValue::Value(val) = entry.value else {
                    continue;
                };
                let full_len = u16::try_from(4 + entry.key.len())
                    .or_raise(|| IndexError::new("export key length overflow"))?;
                w.write_all(&full_len.to_be_bytes()).or_raise(write_error)?;
                w.write_all(&prefix).or_raise(write_error)?;
                w.write_all(&entry.key).or_raise(write_error)?;
                w.write_all(&val).or_raise(write_error)?;
            }
        }
        w.write_all(&[0, 0]).or_raise(write_error)?;

        w.flush().or_raise(write_error)?;
        drop(w);
        tmp.as_file()
            .sync_all()
            .or_raise(|| IndexError::new("sync index checkpoint"))?;
        tmp.persist(path)
            .or_raise(|| IndexError::new("publish index checkpoint"))?;
        Ok(())
    }

    /// Restore a portable `PBI1` or `PBI2` logical checkpoint into a fresh directory.
    pub fn restore(path: &Path, dir: &Path) -> Result<Self> {
        ensure!(
            !dir.exists(),
            IndexError::new("restore requires a fresh directory")
        );
        let mut r =
            BufReader::new(File::open(path).or_raise(|| IndexError::new("open index checkpoint"))?);
        let read_error = || IndexError::new("read index checkpoint");
        let mut magic = [0u8; 4];
        r.read_exact(&mut magic).or_raise(read_error)?;
        ensure!(
            &magic == b"PBI1" || &magic == b"PBI2",
            IndexError::new("invalid checkpoint")
        );

        let tmp = tempfile::tempdir_in(parent_dir(dir))
            .or_raise(|| IndexError::new("create restore directory"))?;
        {
            let idx = Self::open(tmp.path())?;
            // Section 1: metadata cursors.
            let mut cursors: BTreeMap<u32, Cursor> = BTreeMap::new();
            loop {
                let mut len = [0u8; 2];
                r.read_exact(&mut len).or_raise(read_error)?;
                let n = u16::from_be_bytes(len);
                if n == 0 {
                    break;
                }
                ensure!(n == 4, IndexError::new("invalid meta key"));
                let mut k = [0u8; 4];
                r.read_exact(&mut k).or_raise(read_error)?;
                let table_id = u32::from_be_bytes(k);
                let mut v = vec![0u8; if &magic == b"PBI2" { 48 } else { 16 }];
                r.read_exact(&mut v).or_raise(read_error)?;
                cursors.insert(table_id, Cursor::decode(&v)?);
            }

            // Section 2: rows, streamed in bounded chunks per table.
            let mut writer = idx.writer.lock().unwrap();
            let mut staged = StagedFiles::new();
            let mut buffers: BTreeMap<u32, BTreeMap<Vec<u8>, RowLocation>> = BTreeMap::new();
            let mut table_runs: BTreeMap<u32, Vec<Arc<SstFile>>> = BTreeMap::new();
            let mut buffered_bytes = 0usize;
            let flush_threshold = 2 << 20;

            loop {
                let mut len = [0u8; 2];
                r.read_exact(&mut len).or_raise(read_error)?;
                let n = u16::from_be_bytes(len);
                if n == 0 {
                    break;
                }
                ensure!(n >= 4, IndexError::new("invalid key"));
                let mut k = vec![0u8; n as usize];
                let mut v = [0u8; 16];
                r.read_exact(&mut k).or_raise(read_error)?;
                r.read_exact(&mut v).or_raise(read_error)?;
                let table_id = u32::from_be_bytes([k[0], k[1], k[2], k[3]]);
                let pk = k[4..].to_vec();
                let loc = RowLocation::decode(&v)?;
                buffered_bytes += pk.len() + 64;
                buffers.entry(table_id).or_default().insert(pk, loc);
                if buffered_bytes >= flush_threshold {
                    for (tid, map) in std::mem::take(&mut buffers) {
                        let runs = idx.flush_sorted_chunk(&mut writer, &map, &mut staged)?;
                        table_runs.entry(tid).or_default().extend(runs);
                    }
                    buffered_bytes = 0;
                }
            }
            for (tid, map) in buffers {
                let runs = idx.flush_sorted_chunk(&mut writer, &map, &mut staged)?;
                table_runs.entry(tid).or_default().extend(runs);
            }
            ensure!(
                r.read(&mut magic).or_raise(read_error)? == 0,
                IndexError::new("trailing checkpoint bytes")
            );

            let mut version = Version::default();
            let all_tables: BTreeMap<u32, Cursor> = {
                let mut m = cursors;
                for &tid in table_runs.keys() {
                    m.entry(tid).or_default();
                }
                m
            };
            for (tid, cursor) in all_tables {
                let runs = table_runs.remove(&tid).unwrap_or_default();
                let levels = idx.finalize_rebuilt_runs(&mut writer, runs, &mut staged)?;
                let mut tv = TableVersion {
                    cursor,
                    generation: 1,
                    levels,
                };
                tv.trim_empty_levels();
                version.tables.insert(tid, tv);
            }
            idx.publish_version(&mut writer, version, &mut staged, Vec::new())?;
            drop(writer);
        }
        std::fs::rename(tmp.path(), dir).or_raise(|| IndexError::new("install restored index"))?;
        Self::open(dir)
    }

    /// Normalize a list of freshly-built SST runs into clean non-overlapping L1 SSTs.
    /// If the runs are already strictly ascending and non-overlapping, avoids any rewrite.
    fn finalize_rebuilt_runs(
        &self,
        writer: &mut WriterState,
        runs: Vec<Arc<SstFile>>,
        staged: &mut StagedFiles,
    ) -> Result<Vec<Vec<Arc<SstFile>>>> {
        let l1 = self.merge_runs(writer, runs, true, true, staged)?;
        if l1.is_empty() {
            Ok(Vec::new())
        } else {
            Ok(vec![Vec::new(), l1])
        }
    }
}

impl PkIndex for LsmPkIndex {
    fn metrics(&self) -> Option<IndexMetrics> {
        Some(LsmPkIndex::metrics(self))
    }

    fn visit(
        &self,
        table: u32,
        emit: &mut dyn FnMut(EncodedPk, RowLocation) -> Result<()>,
    ) -> Result<()> {
        let snap = self.snapshot();
        let Some(tv) = snap.tables.get(&table) else {
            return Ok(());
        };
        for item in tv.scan_iter(false)? {
            let entry = item?;
            if let SstValue::Value(val) = entry.value {
                emit(EncodedPk(entry.key), RowLocation::decode(&val)?)?;
            }
        }
        Ok(())
    }

    fn get_batch(&self, table: u32, keys: &[EncodedPk]) -> Result<Vec<Option<RowLocation>>> {
        let snap = self.snapshot();
        let Some(tv) = snap.tables.get(&table) else {
            return Ok(vec![None; keys.len()]);
        };
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            let hash = hash_key(&key.0);
            out.push(tv.get(&key.0, hash)?);
        }
        Ok(out)
    }

    fn get_with_cursor(
        &self,
        table: u32,
        key: &EncodedPk,
    ) -> Result<(Cursor, Option<RowLocation>)> {
        let snap = self.snapshot();
        let Some(tv) = snap.tables.get(&table) else {
            return Ok((Cursor::default(), None));
        };
        let hash = hash_key(&key.0);
        let loc = tv.get(&key.0, hash)?;
        Ok((tv.cursor, loc))
    }

    fn cursor(&self, table: u32) -> Result<Cursor> {
        let snap = self.snapshot();
        Ok(snap
            .tables
            .get(&table)
            .map_or_else(Cursor::default, |tv| tv.cursor))
    }

    fn supports_streaming_apply(&self) -> bool {
        true
    }

    fn apply_stream(
        &self,
        table: u32,
        c: Cursor,
        reset: bool,
        ops: &mut StreamOps<'_>,
    ) -> Result<()> {
        let mut writer = self.writer.lock().unwrap();
        let current = self.snapshot();
        let old_tv = current.tables.get(&table);
        let old_cursor = old_tv.map_or_else(Cursor::default, |tv| tv.cursor);
        ensure!(
            reset || old_cursor.lsn <= c.lsn,
            IndexError::new("LSN regression")
        );

        let chunk_limit = self.rebuild_chunk_bytes();
        let mut staged = StagedFiles::new();
        let mut runs: Vec<(u8, Vec<Arc<SstFile>>)> = Vec::new();
        let mut chunk: BTreeMap<Vec<u8>, Option<RowLocation>> = BTreeMap::new();
        let mut chunk_bytes = 0usize;
        let mut had_delete = false;
        let mut tracker = WriteBufferTracker::new(&self.active_write_bytes);

        ops(&mut |op| {
            let (k, v) = match op {
                IndexOp::Put(pk, loc) => (pk.0, Some(loc)),
                IndexOp::Delete(pk) => {
                    had_delete = true;
                    (pk.0, None)
                }
                IndexOp::CasUpdateByLsn {
                    key,
                    expected,
                    max_lsn,
                    new_loc,
                } => {
                    let old = if let Some(val) = chunk.get(&key.0) {
                        *val
                    } else {
                        let h = hash_key(&key.0);
                        let mut found = None;
                        for (_, group) in runs.iter().rev() {
                            let pos = group
                                .partition_point(|sst| sst.min_key.as_ref() <= key.0.as_slice());
                            if pos > 0
                                && let Some(sv) = group[pos - 1].get(&key.0, h)?
                            {
                                found = Some(decode_row_value(sv)?);
                                break;
                            }
                        }
                        match found {
                            Some(val) => val,
                            None if !reset => match old_tv {
                                Some(tv) => tv.get(&key.0, h)?,
                                None => None,
                            },
                            None => None,
                        }
                    };
                    ensure!(
                        old == Some(expected) && expected.commit_lsn <= max_lsn,
                        IndexError::new("unexplained compaction index mismatch")
                    );
                    (key.0, Some(new_loc))
                }
            };
            ensure!(
                k.len() <= MAX_PK_LEN,
                IndexError::new("key exceeds index limit")
            );
            let entry_bytes = k.len() + 64;
            if !chunk.is_empty() && chunk_bytes.saturating_add(entry_bytes) > chunk_limit {
                let flushed = self.flush_sorted_iter(
                    &mut writer,
                    chunk.iter().map(|(k, v)| (k.as_slice(), *v)),
                    false,
                    &mut staged,
                )?;
                self.push_stream_run(&mut writer, &mut runs, flushed, &mut staged)?;
                chunk.clear();
                chunk_bytes = 0;
                tracker.set(0);
            }
            if chunk.insert(k, v).is_none() {
                chunk_bytes = chunk_bytes.saturating_add(entry_bytes);
                tracker.set(chunk_bytes);
            }
            Ok(())
        })?;

        let final_ssts = if runs.is_empty() {
            if chunk.is_empty() {
                Vec::new()
            } else if reset && had_delete {
                self.flush_sorted_iter(
                    &mut writer,
                    chunk
                        .iter()
                        .filter_map(|(k, v)| v.map(|loc| (k.as_slice(), Some(loc)))),
                    true,
                    &mut staged,
                )?
            } else {
                self.flush_sorted_iter(
                    &mut writer,
                    chunk.iter().map(|(k, v)| (k.as_slice(), *v)),
                    true,
                    &mut staged,
                )?
            }
        } else {
            if !chunk.is_empty() {
                let flushed = self.flush_sorted_iter(
                    &mut writer,
                    chunk.iter().map(|(k, v)| (k.as_slice(), *v)),
                    false,
                    &mut staged,
                )?;
                self.push_stream_run(&mut writer, &mut runs, flushed, &mut staged)?;
            }
            let groups: Vec<Vec<Arc<SstFile>>> = runs.into_iter().map(|(_, g)| g).collect();
            self.merge_run_groups(&mut writer, groups, reset, true, &mut staged)?
        };
        chunk.clear();
        tracker.set(0);
        drop(tracker);

        let mut new_version = (*current).clone();
        if reset {
            let mut obsolete = Vec::new();
            let next_gen = if let Some(prev) = new_version.tables.get(&table) {
                for lvl in &prev.levels {
                    obsolete.extend(lvl.iter().cloned());
                }
                prev.generation.saturating_add(1)
            } else {
                1
            };
            let mut tv = TableVersion {
                cursor: c,
                generation: next_gen,
                levels: if final_ssts.is_empty() {
                    Vec::new()
                } else {
                    vec![Vec::new(), final_ssts]
                },
            };
            tv.trim_empty_levels();
            new_version.tables.insert(table, tv);
            return self.publish_version(&mut writer, new_version, &mut staged, obsolete);
        }

        let tv = new_version.tables.entry(table).or_default();
        tv.cursor = c;
        if !final_ssts.is_empty() {
            if tv.levels.is_empty() {
                tv.levels.push(Vec::new());
            }
            tv.levels[0].extend(final_ssts);
        }
        self.publish_version(&mut writer, new_version, &mut staged, Vec::new())?;
        drop(staged);
        self.maybe_compact(&mut writer, table)
    }

    fn apply_batch(&self, table: u32, ops: &[IndexOp], c: Cursor, reset: bool) -> Result<()> {
        if reset {
            let mut updates: BTreeMap<&[u8], Option<RowLocation>> = BTreeMap::new();
            for op in ops {
                apply_op_into(&mut updates, op, |_| Ok(None))?;
            }
            return self.rebuild(table, c, &mut |emit| {
                for (k, v) in &updates {
                    if let Some(loc) = v {
                        emit(EncodedPk(k.to_vec()), *loc)?;
                    }
                }
                Ok(())
            });
        }

        let mut writer = self.writer.lock().unwrap();
        let current = self.snapshot();
        let old_tv = current.tables.get(&table);
        let old_cursor = old_tv.map_or_else(Cursor::default, |tv| tv.cursor);
        ensure!(old_cursor.lsn <= c.lsn, IndexError::new("LSN regression"));

        // Fold ops without copying key bytes.
        let mut updates: BTreeMap<&[u8], Option<RowLocation>> = BTreeMap::new();
        for op in ops {
            apply_op_into(&mut updates, op, |k| {
                let Some(tv) = old_tv else {
                    return Ok(None);
                };
                tv.get(k, hash_key(k))
            })?;
        }

        let mut staged = StagedFiles::new();
        let mut new_ssts = Vec::new();
        if !updates.is_empty() {
            let max_entries = self.max_sst_entries();
            let target_bytes = level_target_file_bytes(1);
            let mut builder: Option<SstBuilder> = None;
            for (k, v) in &updates {
                let encoded = v.map(RowLocation::encode);
                let val_slice = encoded.as_ref().map(|b| &b[..]);
                let b = match &mut builder {
                    Some(b) => b,
                    None => {
                        let id = writer.alloc_sst_id();
                        builder.insert(SstBuilder::create(
                            id,
                            &self.dir,
                            true,
                            DEFAULT_BLOCK_BYTES,
                        )?)
                    }
                };
                b.add(k, val_slice)?;
                if b.estimated_file_bytes() >= target_bytes || b.entry_count() >= max_entries {
                    let finished = builder.take().unwrap().finish(self.cache.clone())?;
                    staged.push(finished.clone());
                    new_ssts.push(finished);
                }
            }
            if let Some(b) = builder.take() {
                let finished = b.finish(self.cache.clone())?;
                staged.push(finished.clone());
                new_ssts.push(finished);
            }
        }

        let mut new_version = (*current).clone();
        let tv = new_version.tables.entry(table).or_default();
        tv.cursor = c;
        if !new_ssts.is_empty() {
            if tv.levels.is_empty() {
                tv.levels.push(Vec::new());
            }
            tv.levels[0].extend(new_ssts);
        }
        self.publish_version(&mut writer, new_version, &mut staged, Vec::new())?;
        self.maybe_compact(&mut writer, table)?;
        Ok(())
    }

    fn rebuild(&self, table: u32, cursor: Cursor, scan: &mut Rebuild<'_>) -> Result<()> {
        let mut writer = self.writer.lock().unwrap();
        let current = self.snapshot();
        let expected = current
            .tables
            .get(&table)
            .map_or_else(Cursor::default, |tv| tv.cursor);
        self.rebuild_locked(&mut writer, &current, table, expected, cursor, scan)
    }

    fn rebuild_if(
        &self,
        table: u32,
        expected: Cursor,
        next: Cursor,
        scan: &mut Rebuild<'_>,
    ) -> Result<()> {
        let mut writer = self.writer.lock().unwrap();
        let current = self.snapshot();
        self.rebuild_locked(&mut writer, &current, table, expected, next, scan)
    }
}

impl LsmPkIndex {
    fn rebuild_locked(
        &self,
        writer: &mut WriterState,
        current: &Arc<Version>,
        table: u32,
        expected: Cursor,
        next: Cursor,
        scan: &mut Rebuild<'_>,
    ) -> Result<()> {
        let cur = current
            .tables
            .get(&table)
            .map_or_else(Cursor::default, |tv| tv.cursor);
        ensure!(
            cur == expected,
            IndexError::new("installation cursor changed")
        );

        let chunk_limit = self.rebuild_chunk_bytes();
        let mut staged = StagedFiles::new();
        let mut runs = Vec::new();
        let mut chunk: BTreeMap<Vec<u8>, RowLocation> = BTreeMap::new();
        let mut chunk_bytes = 0usize;
        let mut tracker = WriteBufferTracker::new(&self.active_write_bytes);

        scan(&mut |pk, loc| {
            ensure!(
                pk.0.len() <= MAX_PK_LEN,
                IndexError::new("key exceeds index limit")
            );
            let entry_bytes = pk.0.len() + 64;
            if !chunk.is_empty() && chunk_bytes.saturating_add(entry_bytes) > chunk_limit {
                let flushed = self.flush_sorted_chunk(writer, &chunk, &mut staged)?;
                runs.extend(flushed);
                chunk.clear();
                chunk_bytes = 0;
                tracker.set(0);
            }
            if chunk.insert(pk.0, loc).is_none() {
                chunk_bytes = chunk_bytes.saturating_add(entry_bytes);
                tracker.set(chunk_bytes);
            }
            Ok(())
        })?;

        if !chunk.is_empty() {
            let flushed = self.flush_sorted_chunk(writer, &chunk, &mut staged)?;
            runs.extend(flushed);
            chunk.clear();
            tracker.set(0);
        }
        drop(tracker);

        let levels = self.finalize_rebuilt_runs(writer, runs, &mut staged)?;

        let mut new_version = (**current).clone();
        let mut obsolete = Vec::new();
        let next_gen = if let Some(old_tv) = new_version.tables.get(&table) {
            for lvl in &old_tv.levels {
                obsolete.extend(lvl.iter().cloned());
            }
            old_tv.generation.saturating_add(1)
        } else {
            1
        };
        let mut tv = TableVersion {
            cursor: next,
            generation: next_gen,
            levels,
        };
        tv.trim_empty_levels();
        new_version.tables.insert(table, tv);

        self.publish_version(writer, new_version, &mut staged, obsolete)
    }
}

fn apply_op_into<'a>(
    out: &mut BTreeMap<&'a [u8], Option<RowLocation>>,
    op: &'a IndexOp,
    lookup: impl Fn(&[u8]) -> Result<Option<RowLocation>>,
) -> Result<()> {
    let (k, v) = match op {
        IndexOp::Put(k, v) => (k.0.as_slice(), Some(*v)),
        IndexOp::Delete(k) => (k.0.as_slice(), None),
        IndexOp::CasUpdateByLsn {
            key,
            expected,
            max_lsn,
            new_loc,
        } => {
            let k = key.0.as_slice();
            let old = match out.get(k) {
                Some(x) => *x,
                None => lookup(k)?,
            };
            ensure!(
                old == Some(*expected) && expected.commit_lsn <= *max_lsn,
                IndexError::new("unexplained compaction index mismatch")
            );
            (k, Some(*new_loc))
        }
    };
    ensure!(
        k.len() <= MAX_PK_LEN,
        IndexError::new("key exceeds index limit")
    );
    out.insert(k, v);
    Ok(())
}

fn decode_row_value(v: SstValue) -> Result<Option<RowLocation>> {
    match v {
        SstValue::Value(bytes) => Ok(Some(RowLocation::decode(&bytes)?)),
        SstValue::Tombstone => Ok(None),
    }
}

fn level_max_bytes(level_idx: usize) -> u64 {
    let exp = u32::try_from(level_idx.saturating_sub(1)).unwrap_or(6);
    L1_MAX_BYTES.saturating_mul(10u64.saturating_pow(exp.min(6)))
}

fn level_target_file_bytes(level_idx: usize) -> u64 {
    let shift = level_idx.saturating_sub(1).min(3);
    (4u64 << 20) << shift
}

fn pick_overflow_level(tv: &TableVersion) -> Option<usize> {
    let mut best: Option<(usize, u128)> = None;
    for (idx, level) in tv.levels.iter().enumerate().skip(1) {
        if level.is_empty() {
            continue;
        }
        let bytes: u64 = level.iter().map(|s| s.file_size).sum();
        let target = level_max_bytes(idx);
        if bytes > target {
            let score = u128::from(bytes) * 1000 / u128::from(target.max(1));
            if best.is_none_or(|(_, best_score)| score > best_score) {
                best = Some((idx, score));
            }
        }
    }
    best.map(|(idx, _)| idx)
}

fn parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    }
}

fn has_deeper_overlap(
    levels: &[Vec<Arc<SstFile>>],
    start_level: usize,
    min_key: &[u8],
    max_key: &[u8],
) -> bool {
    for level in levels.iter().skip(start_level) {
        for sst in level {
            if sst.overlaps(min_key, max_key) {
                return true;
            }
        }
    }
    false
}
