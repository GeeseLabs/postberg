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
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;

use exn::ResultExt;
use exn::ensure;

use crate::IndexError;
use crate::Result;
use crate::cache::IndexCache;
use crate::merge::LevelIter;
use crate::merge::MergeIter;
use crate::merge::RunSource;
use crate::sst::DEFAULT_BLOCK_BYTES;
use crate::sst::SstBuilder;
use crate::sst::SstFile;
use crate::sst::SstValue;
use crate::sst::hash_key;

const SPILL_COMPACT_TRIGGER: usize = 8;
/// Cap entries per spill SST so filter construction scratch stays <= ~2 MiB even for huge
/// transactions.
const SPILL_MAX_SST_ENTRIES: u64 = 65_536;
const SPILL_TARGET_SST_BYTES: u64 = 8 << 20;

/// One sorted, strictly non-overlapping generation of SST files within a spill scope.
type RunGroup = Vec<Arc<SstFile>>;

struct SpillInner {
    next_sst_id: u64,
    scopes: BTreeMap<u32, Vec<RunGroup>>,
}

/// Ephemeral, WAL-less sorted-SST pointer index shared across temporary spill scopes.
///
/// Each scope owns an isolated stack of immutable sorted SST run-groups (newest wins) with zero
/// WAL, zero background threads, bounded LRU cache memory, and O(1) instant scope reclamation.
pub struct SpillStore {
    dir: PathBuf,
    cache: Arc<IndexCache>,
    inner: Mutex<SpillInner>,
}

impl SpillStore {
    /// Open an ephemeral spill store inside `dir` with an exact `cache_bytes` memory cap.
    pub fn open(dir: impl AsRef<Path>, cache_bytes: usize) -> Result<Self> {
        ensure!(cache_bytes > 0, IndexError::new("invalid spill cache size"));
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir).or_raise(|| IndexError::new("create spill store dir"))?;
        Ok(Self {
            dir,
            cache: Arc::new(IndexCache::new(cache_bytes)),
            inner: Mutex::new(SpillInner {
                next_sst_id: 1,
                scopes: BTreeMap::new(),
            }),
        })
    }

    fn alloc_id(&self) -> u64 {
        let mut inner = self.inner.lock().unwrap();
        let id = inner.next_sst_id;
        inner.next_sst_id = inner.next_sst_id.saturating_add(1);
        id
    }

    /// Flush a strictly sorted iterator of `(key, 20-byte pointer)` entries into one immutable
    /// run-group for `scope`. Compacts automatically when the scope reaches the run-group limit.
    pub fn write_sorted_run<'a>(
        &self,
        scope: u32,
        entries: impl IntoIterator<Item = (&'a [u8], [u8; 20])>,
    ) -> Result<()> {
        let mut group: RunGroup = Vec::new();
        let mut builder: Option<SstBuilder> = None;

        let write_result: Result<()> = (|| {
            for (key, ptr) in entries {
                let b = match &mut builder {
                    Some(b) => b,
                    None => builder.insert(SstBuilder::create(
                        self.alloc_id(),
                        &self.dir,
                        false,
                        DEFAULT_BLOCK_BYTES,
                    )?),
                };
                b.add(key, Some(&ptr))?;
                if b.estimated_file_bytes() >= SPILL_TARGET_SST_BYTES
                    || b.entry_count() >= SPILL_MAX_SST_ENTRIES
                {
                    group.push(builder.take().unwrap().finish(self.cache.clone())?);
                }
            }
            if let Some(b) = builder.take() {
                group.push(b.finish(self.cache.clone())?);
            }
            Ok(())
        })();

        if let Err(err) = write_result {
            for sst in group {
                sst.mark_unlink_on_drop();
            }
            return Err(err);
        }
        if group.is_empty() {
            return Ok(());
        }

        let compact_inputs = {
            let mut inner = self.inner.lock().unwrap();
            let runs = inner.scopes.entry(scope).or_default();
            runs.push(group);
            if runs.len() >= SPILL_COMPACT_TRIGGER {
                Some(runs.clone())
            } else {
                None
            }
        };

        if let Some(inputs) = compact_inputs {
            self.compact_scope(scope, inputs)?;
        }
        Ok(())
    }

    fn compact_scope(&self, scope: u32, inputs: Vec<RunGroup>) -> Result<()> {
        let mut sources = Vec::with_capacity(inputs.len());
        for group in inputs.iter().rev() {
            sources.push(RunSource::Level(LevelIter::new(group.clone(), false)));
        }
        let mut merged: RunGroup = Vec::new();
        let mut builder: Option<SstBuilder> = None;
        let merge_result: Result<()> = (|| {
            for item in MergeIter::new(sources, true)? {
                let entry = item?;
                if let SstValue::Value(val) = entry.value {
                    let b = match &mut builder {
                        Some(b) => b,
                        None => builder.insert(SstBuilder::create(
                            self.alloc_id(),
                            &self.dir,
                            false,
                            DEFAULT_BLOCK_BYTES,
                        )?),
                    };
                    b.add(&entry.key, Some(&val))?;
                    if b.estimated_file_bytes() >= SPILL_TARGET_SST_BYTES
                        || b.entry_count() >= SPILL_MAX_SST_ENTRIES
                    {
                        merged.push(builder.take().unwrap().finish(self.cache.clone())?);
                    }
                }
            }
            if let Some(b) = builder.take() {
                merged.push(b.finish(self.cache.clone())?);
            }
            Ok(())
        })();

        if let Err(err) = merge_result {
            for sst in merged {
                sst.mark_unlink_on_drop();
            }
            return Err(err);
        }

        let mut inner = self.inner.lock().unwrap();
        let Some(runs) = inner.scopes.get_mut(&scope) else {
            for sst in merged {
                sst.mark_unlink_on_drop();
            }
            return Ok(());
        };
        let matches_prefix = runs.len() >= inputs.len()
            && runs[..inputs.len()].iter().zip(&inputs).all(|(a, b)| {
                a.len() == b.len() && a.iter().zip(b).all(|(x, y)| Arc::ptr_eq(x, y))
            });
        if matches_prefix {
            let tail = runs.split_off(inputs.len());
            runs.clear();
            if !merged.is_empty() {
                runs.push(merged);
            }
            runs.extend(tail);
            for group in inputs {
                for old in group {
                    old.mark_unlink_on_drop();
                }
            }
        } else {
            for sst in merged {
                sst.mark_unlink_on_drop();
            }
        }
        Ok(())
    }

    /// Look up the latest 20-byte pointer for `key` within `scope`.
    pub fn get(&self, scope: u32, key: &[u8]) -> Result<Option<[u8; 20]>> {
        let runs = {
            let inner = self.inner.lock().unwrap();
            match inner.scopes.get(&scope) {
                Some(r) => r.clone(),
                None => return Ok(None),
            }
        };
        let hash = hash_key(key);
        for group in runs.iter().rev() {
            let pos = group.partition_point(|sst| sst.min_key.as_ref() <= key);
            if pos > 0
                && let Some(SstValue::Value(v)) = group[pos - 1].get(key, hash)?
            {
                let ptr: [u8; 20] = v
                    .try_into()
                    .map_err(|_| IndexError::new("invalid spill pointer width"))?;
                return Ok(Some(ptr));
            }
        }
        Ok(None)
    }

    /// Streaming sorted iterator over all live `(key, 20-byte pointer)` pairs in `scope`.
    pub fn iter_scope(&self, scope: u32) -> Result<SpillScopeIter> {
        let runs = {
            let inner = self.inner.lock().unwrap();
            match inner.scopes.get(&scope) {
                Some(r) => r.clone(),
                None => Vec::new(),
            }
        };
        let mut sources = Vec::with_capacity(runs.len());
        for group in runs.iter().rev() {
            sources.push(RunSource::Level(LevelIter::new(group.clone(), false)));
        }
        Ok(SpillScopeIter(MergeIter::new(sources, true)?))
    }

    /// Visit all live keys in `scope` in strictly ascending key order (newest write wins).
    pub fn visit_scope(
        &self,
        scope: u32,
        mut emit: impl FnMut(&[u8], [u8; 20]) -> Result<()>,
    ) -> Result<()> {
        for item in self.iter_scope(scope)? {
            let (key, ptr) = item?;
            emit(&key, ptr)?;
        }
        Ok(())
    }

    /// Reclaim an entire spill scope in O(1) without writing any tombstones.
    pub fn drop_scope(&self, scope: u32) {
        let removed = self.inner.lock().unwrap().scopes.remove(&scope);
        if let Some(runs) = removed {
            for group in runs {
                for sst in group {
                    sst.mark_unlink_on_drop();
                }
            }
        }
    }

    /// Returns whether `scope` has any live entries.
    pub fn scope_is_empty(&self, scope: u32) -> bool {
        self.inner
            .lock()
            .unwrap()
            .scopes
            .get(&scope)
            .is_none_or(Vec::is_empty)
    }

    /// Count distinct live keys across all active scopes (primarily for diagnostics/tests).
    pub fn total_live_keys(&self) -> Result<usize> {
        let scope_ids: Vec<u32> = self.inner.lock().unwrap().scopes.keys().copied().collect();
        let mut total = 0usize;
        for scope in scope_ids {
            self.visit_scope(scope, |_, _| {
                total += 1;
                Ok(())
            })?;
        }
        Ok(total)
    }

    /// Current live cache memory usage in bytes.
    pub fn cache_bytes_used(&self) -> usize {
        self.cache.stats().total_bytes()
    }
}

/// Streaming sorted iterator yielded by [`SpillStore::iter_scope`].
pub struct SpillScopeIter(MergeIter);

impl Iterator for SpillScopeIter {
    type Item = Result<(Vec<u8>, [u8; 20])>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let item = self.0.next()?;
            match item {
                Ok(entry) => {
                    if let SstValue::Value(v) = entry.value {
                        let ptr: std::result::Result<[u8; 20], _> = v.try_into();
                        return Some(ptr.map(|p| (entry.key, p)).map_err(|_| {
                            exn::Exn::new(IndexError::new("invalid spill pointer width"))
                        }));
                    }
                }
                Err(e) => return Some(Err(e)),
            }
        }
    }
}
