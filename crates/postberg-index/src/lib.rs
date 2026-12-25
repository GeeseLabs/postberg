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

//! Ordered primary keys and an atomic, WAL-less SST index per replication stream.
#![forbid(unsafe_code)]

mod cache;
mod lsm;
mod manifest;
mod merge;
mod spill;
mod sst;

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::mpsc::TrySendError;

use exn::ResultExt;
use exn::ensure;

pub use crate::lsm::LsmPkIndex;
pub use crate::spill::SpillScopeIter;
pub use crate::spill::SpillStore;

/// Maximum encoded primary-key width in bytes (leaves room for 4-byte table prefix in checkpoints).
pub const MAX_PK_LEN: usize = 65_531;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexError {
    message: String,
}

impl IndexError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for IndexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for IndexError {}

pub type Result<T> = exn::Result<T, IndexError>;

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EncodedPk(pub Vec<u8>);

/// Bump only with a fenced dictionary and full index rebuild.
pub const PK_CODEC_VERSION: u32 = 1;

impl EncodedPk {
    pub fn i16(mut self, v: i16) -> Self {
        self.0.extend((v ^ i16::MIN).to_be_bytes());
        self
    }
    pub fn i32(mut self, v: i32) -> Self {
        self.0.extend((v ^ i32::MIN).to_be_bytes());
        self
    }
    pub fn i64(mut self, v: i64) -> Self {
        self.0.extend((v ^ i64::MIN).to_be_bytes());
        self
    }
    pub fn uuid(mut self, v: [u8; 16]) -> Self {
        self.0.extend(v);
        self
    }
    pub fn utf8(self, v: &str) -> Self {
        self.bytes(v.as_bytes())
    }
    pub fn bytes(mut self, v: &[u8]) -> Self {
        for &b in v {
            self.0.push(b);
            if b == 0 {
                self.0.push(255)
            }
        }
        self.0.extend([0, 0]);
        self
    }
    fn prefixed(&self, table: u32) -> Vec<u8> {
        [&table.to_be_bytes()[..], &self.0].concat()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(C)]
pub struct RowLocation {
    pub file_id: u32,
    pub row_pos: u32,
    pub commit_lsn: u64,
}

impl RowLocation {
    pub fn encode(self) -> [u8; 16] {
        let mut b = [0; 16];
        b[..4].copy_from_slice(&self.file_id.to_be_bytes());
        b[4..8].copy_from_slice(&self.row_pos.to_be_bytes());
        b[8..].copy_from_slice(&self.commit_lsn.to_be_bytes());
        b
    }
    pub fn decode(b: &[u8]) -> Result<Self> {
        ensure!(b.len() == 16, IndexError::new("invalid location width"));
        let invalid = || IndexError::new("decode row location");
        Ok(Self {
            file_id: u32::from_be_bytes(<[u8; 4]>::try_from(&b[..4]).or_raise(invalid)?),
            row_pos: u32::from_be_bytes(<[u8; 4]>::try_from(&b[4..8]).or_raise(invalid)?),
            commit_lsn: u64::from_be_bytes(<[u8; 8]>::try_from(&b[8..]).or_raise(invalid)?),
        })
    }
}

#[derive(Debug, Clone)]
pub enum IndexOp {
    Put(EncodedPk, RowLocation),
    Delete(EncodedPk),
    CasUpdateByLsn {
        key: EncodedPk,
        expected: RowLocation,
        max_lsn: u64,
        new_loc: RowLocation,
    },
}

// Snapshot ID distinguishes a compaction commit at the same WAL position.
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cursor {
    pub lsn: u64,
    pub snapshot: u64,
    pub dictionary: [u8; 32],
}

impl Cursor {
    pub(crate) fn decode(b: &[u8]) -> Result<Self> {
        ensure!(
            matches!(b.len(), 16 | 48),
            IndexError::new("invalid cursor")
        );
        let invalid = || IndexError::new("decode cursor");
        Ok(Cursor {
            lsn: u64::from_be_bytes(<[u8; 8]>::try_from(&b[..8]).or_raise(invalid)?),
            snapshot: u64::from_be_bytes(<[u8; 8]>::try_from(&b[8..16]).or_raise(invalid)?),
            dictionary: if b.len() == 48 {
                <[u8; 32]>::try_from(&b[16..]).or_raise(invalid)?
            } else {
                [0; 32]
            },
        })
    }
}

pub type Rebuild<'a> =
    dyn FnMut(&mut dyn FnMut(EncodedPk, RowLocation) -> Result<()>) -> Result<()> + 'a;

pub type StreamOps<'a> = dyn FnMut(&mut dyn FnMut(IndexOp) -> Result<()>) -> Result<()> + 'a;

pub trait PkIndex: Send + Sync {
    /// Visit one stable generation in codec order.
    fn visit(
        &self,
        table: u32,
        emit: &mut dyn FnMut(EncodedPk, RowLocation) -> Result<()>,
    ) -> Result<()>;
    fn rebuild_if(
        &self,
        table: u32,
        expected: Cursor,
        next: Cursor,
        scan: &mut Rebuild<'_>,
    ) -> Result<()>;
    fn get_batch(&self, table: u32, keys: &[EncodedPk]) -> Result<Vec<Option<RowLocation>>>;
    /// Atomically return the table's current generation cursor together with
    /// the key's location from that exact same generation. Implementations must
    /// guarantee single-generation consistency so a concurrent generation
    /// switch cannot pair an old cursor with a new location or vice versa.
    fn get_with_cursor(&self, table: u32, key: &EncodedPk)
    -> Result<(Cursor, Option<RowLocation>)>;
    fn cursor(&self, table: u32) -> Result<Cursor>;
    fn committed_lsn(&self, table: u32) -> Result<u64> {
        Ok(self.cursor(table)?.lsn)
    }
    fn rebuild(&self, table: u32, cursor: Cursor, scan: &mut Rebuild<'_>) -> Result<()> {
        let mut ops = vec![];
        scan(&mut |k, l| {
            ops.push(IndexOp::Put(k, l));
            Ok(())
        })?;
        self.apply_batch(table, &ops, cursor, true)
    }
    /// Reset replaces the entire table range, for truncate and cold recovery.
    fn apply_batch(&self, table: u32, ops: &[IndexOp], cursor: Cursor, reset: bool) -> Result<()>;
    /// Whether this backend can stream unbounded `IndexOp` batches out-of-core
    /// within bounded write-buffer memory via [`Self::apply_stream`].
    fn supports_streaming_apply(&self) -> bool {
        false
    }
    /// Apply a streaming sequence of [`IndexOp`] mutations atomically under `cursor`.
    fn apply_stream(
        &self,
        table: u32,
        cursor: Cursor,
        reset: bool,
        ops: &mut StreamOps<'_>,
    ) -> Result<()> {
        let mut buf = Vec::new();
        ops(&mut |op| {
            buf.push(op);
            Ok(())
        })?;
        self.apply_batch(table, &buf, cursor, reset)
    }
    /// Live index memory and SST footprint metrics, when supported by the backend.
    fn metrics(&self) -> Option<IndexMetrics> {
        None
    }
}

type Changes = BTreeMap<Vec<u8>, Option<RowLocation>>;
fn changes(
    table: u32,
    ops: &[IndexOp],
    reset: bool,
    lookup: impl Fn(&[u8]) -> Result<Option<RowLocation>>,
) -> Result<Changes> {
    let mut out = Changes::new();
    for op in ops {
        let (k, v) = match op {
            IndexOp::Put(k, v) => (k.prefixed(table), Some(*v)),
            IndexOp::Delete(k) => (k.prefixed(table), None),
            IndexOp::CasUpdateByLsn {
                key,
                expected,
                max_lsn,
                new_loc,
            } => {
                let k = key.prefixed(table);
                let old = match out.get(&k) {
                    Some(x) => *x,
                    None if reset => None,
                    None => lookup(&k)?,
                };
                ensure!(
                    old == Some(*expected) && expected.commit_lsn <= *max_lsn,
                    IndexError::new("unexplained compaction index mismatch")
                );
                (k, Some(*new_loc))
            }
        };
        ensure!(k.len() <= 65535, IndexError::new("key exceeds index limit"));
        out.insert(k, v);
    }
    Ok(out)
}

#[derive(Default)]
struct State {
    rows: BTreeMap<Vec<u8>, RowLocation>,
    cursors: BTreeMap<u32, Cursor>,
}

#[derive(Default)]
pub struct InMemoryPkIndex(Mutex<State>);

impl PkIndex for InMemoryPkIndex {
    fn visit(
        &self,
        t: u32,
        emit: &mut dyn FnMut(EncodedPk, RowLocation) -> Result<()>,
    ) -> Result<()> {
        for (k, l) in &self.0.lock().unwrap().rows {
            if k.starts_with(&t.to_be_bytes()) {
                emit(EncodedPk(k[4..].to_vec()), *l)?;
            }
        }
        Ok(())
    }
    fn rebuild_if(
        &self,
        t: u32,
        expected: Cursor,
        next: Cursor,
        scan: &mut Rebuild<'_>,
    ) -> Result<()> {
        let mut rows = BTreeMap::new();
        scan(&mut |pk, loc| {
            ensure!(
                rows.insert(pk.prefixed(t), loc).is_none(),
                IndexError::new("duplicate key")
            );
            Ok(())
        })?;
        let mut s = self.0.lock().unwrap();
        ensure!(
            s.cursors.get(&t).copied().unwrap_or_default() == expected,
            IndexError::new("installation cursor changed")
        );
        s.rows.retain(|k, _| !k.starts_with(&t.to_be_bytes()));
        s.rows.append(&mut rows);
        s.cursors.insert(t, next);
        Ok(())
    }
    fn get_batch(&self, t: u32, keys: &[EncodedPk]) -> Result<Vec<Option<RowLocation>>> {
        let s = self.0.lock().unwrap();
        Ok(keys
            .iter()
            .map(|k| s.rows.get(&k.prefixed(t)).copied())
            .collect())
    }
    fn get_with_cursor(&self, t: u32, key: &EncodedPk) -> Result<(Cursor, Option<RowLocation>)> {
        let s = self.0.lock().unwrap();
        Ok((
            s.cursors.get(&t).copied().unwrap_or_default(),
            s.rows.get(&key.prefixed(t)).copied(),
        ))
    }
    fn cursor(&self, t: u32) -> Result<Cursor> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .cursors
            .get(&t)
            .copied()
            .unwrap_or_default())
    }
    fn apply_batch(&self, t: u32, ops: &[IndexOp], c: Cursor, reset: bool) -> Result<()> {
        let mut s = self.0.lock().unwrap();
        ensure!(
            reset || s.cursors.get(&t).is_none_or(|old| old.lsn <= c.lsn),
            IndexError::new("LSN regression")
        );
        let updates = changes(t, ops, reset, |k| Ok(s.rows.get(k).copied()))?;
        if reset {
            s.rows.retain(|k, _| !k.starts_with(&t.to_be_bytes()))
        }
        for (k, v) in updates {
            if let Some(v) = v {
                s.rows.insert(k, v);
            } else {
                s.rows.remove(&k);
            }
        }
        s.cursors.insert(t, c);
        Ok(())
    }
}

/// Memory and L0 compaction budget for one [`LsmPkIndex`] instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IndexBudget {
    /// Strict byte ceiling for the shared LRU cache (data blocks, filters, and block indices).
    pub cache_bytes: u64,
    /// Maximum staging buffer size used during chunked rebuilds and SST filter construction.
    pub write_buffer_bytes: u64,
    /// Minimum staging-slot budget factor (kept `>= 8` for process-wide budget partitioning).
    pub max_memtables: usize,
    /// L0 file count soft threshold (compaction triggers before reaching `l0_stall`).
    pub l0_stall: usize,
    /// L0 file count hard ceiling (`l0_halt > l0_stall`).
    pub l0_halt: usize,
}

impl Default for IndexBudget {
    fn default() -> Self {
        Self {
            cache_bytes: 64 << 20,
            write_buffer_bytes: 64 << 20,
            max_memtables: 12,
            l0_stall: 16,
            l0_halt: 32,
        }
    }
}

impl IndexBudget {
    pub(crate) fn validate(self) -> Result<()> {
        ensure!(
            self.max_memtables >= 8
                && self.cache_bytes > 0
                && self.l0_stall > 0
                && self.l0_halt > self.l0_stall,
            IndexError::new("invalid index budget")
        );
        let slot = self.write_buffer_bytes / self.max_memtables as u64;
        ensure!(
            slot >= 64 << 10,
            IndexError::new("write-buffer slot budget below 64 KiB")
        );
        Ok(())
    }

    /// Partition a process-wide index cache and write-buffer ceiling across `table_count`
    /// destination databases while keeping every table above the 64 KiB per-slot floor.
    pub fn for_tables(
        total_cache_bytes: u64,
        total_write_buffer_bytes: u64,
        table_count: usize,
    ) -> Result<Self> {
        let tables = u64::try_from(table_count.max(1))
            .or_raise(|| IndexError::new("convert index table count"))?;
        let max_memtables = 8usize;
        let cache_bytes = (total_cache_bytes / tables).max(64 << 10);
        let write_buffer_bytes = total_write_buffer_bytes / tables;
        ensure!(
            write_buffer_bytes / max_memtables as u64 >= 64 << 10,
            IndexError::new(format!(
                "process index write-buffer budget ({total_write_buffer_bytes} B) cannot cover {tables} tables"
            ))
        );
        Ok(Self {
            cache_bytes,
            write_buffer_bytes,
            max_memtables,
            l0_stall: 16,
            l0_halt: 32,
        })
    }

    pub fn total_bytes(&self) -> u64 {
        self.cache_bytes.saturating_add(self.write_buffer_bytes)
    }
}

/// Exact live memory and disk footprint metrics reported by [`LsmPkIndex::metrics`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IndexMetrics {
    pub cache_capacity_bytes: usize,
    pub cache_data_block_bytes: usize,
    pub cache_filter_bytes: usize,
    pub cache_index_bytes: usize,
    pub sst_metadata_bytes: usize,
    pub write_buffer_bytes: usize,
    pub sst_count: usize,
    pub l0_count: usize,
    pub total_sst_bytes: u64,
}

impl IndexMetrics {
    /// Total bytes currently resident in the bounded LRU cache.
    pub fn cache_bytes_used(&self) -> usize {
        self.cache_data_block_bytes
            .saturating_add(self.cache_filter_bytes)
            .saturating_add(self.cache_index_bytes)
    }

    /// Total accounted heap memory held by the index (cache + SST headers + active staging).
    pub fn live_memory_bytes(&self) -> usize {
        self.cache_bytes_used()
            .saturating_add(self.sst_metadata_bytes)
            .saturating_add(self.write_buffer_bytes)
    }
}

type Job = Box<dyn FnOnce(&LsmPkIndex) + Send>;

/// A bounded, single-writer lane. Submission never waits on disk or a full queue.
#[derive(Clone)]
pub struct IndexExecutor(std::sync::mpsc::SyncSender<Job>);

impl IndexExecutor {
    pub fn new(index: Arc<LsmPkIndex>, capacity: usize) -> Result<Self> {
        ensure!(capacity > 0, IndexError::new("empty index executor queue"));
        let (tx, rx) = std::sync::mpsc::sync_channel::<Job>(capacity);
        std::thread::Builder::new()
            .name("postberg-index".into())
            .spawn(move || {
                for job in rx {
                    job(&index);
                }
            })
            .or_raise(|| IndexError::new("start index executor"))?;
        Ok(Self(tx))
    }

    pub fn submit<T: Send + 'static>(
        &self,
        job: impl FnOnce(&LsmPkIndex) -> Result<T> + Send + 'static,
    ) -> Result<std::sync::mpsc::Receiver<Result<T>>> {
        let (tx, rx) = std::sync::mpsc::channel();
        self.0
            .try_send(Box::new(move |index| {
                let _ = tx.send(job(index));
            }))
            // The rejected job is Send but not Sync. Keep the channel failure without the payload.
            .map_err(|e| match e {
                TrySendError::Full(_) => TrySendError::Full(()),
                TrySendError::Disconnected(_) => TrySendError::Disconnected(()),
            })
            .or_raise(|| IndexError::new("index executor unavailable"))?;
        Ok(rx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restore_preserves_io_error() {
        let dir = tempfile::tempdir().unwrap();
        let err = LsmPkIndex::restore(&dir.path().join("missing"), &dir.path().join("db"))
            .err()
            .unwrap();
        let io = err.frame().children()[0]
            .error()
            .downcast_ref::<std::io::Error>()
            .unwrap();
        assert_eq!(io.kind(), std::io::ErrorKind::NotFound);
    }

    #[test]
    fn order_and_width() {
        let pk = EncodedPk::default;
        assert!(
            pk().i16(-2) < pk().i16(1)
                && pk().i32(i32::MIN) < pk().i32(0)
                && pk().i64(-1) < pk().i64(0)
        );
        assert!(pk().utf8("a").i64(7) < pk().utf8("a\0").i64(-3));
        assert!(pk().uuid([1; 16]) < pk().uuid([2; 16]));
        assert_eq!(size_of::<RowLocation>(), 16);
        let loc = RowLocation {
            file_id: 1,
            row_pos: 2,
            commit_lsn: 3,
        };
        assert_eq!(
            loc.encode(),
            [0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 3]
        );
        assert_eq!(RowLocation::decode(&loc.encode()).unwrap(), loc);
    }

    #[test]
    fn persistence_cas_checkpoint() -> Result<()> {
        let d = tempfile::tempdir().or_raise(|| IndexError::new("create test directory"))?;
        let db = d.path().join("db");
        let cp = d.path().join("cp");
        let keys: Vec<_> = (0..4).map(|i| EncodedPk::default().i32(i)).collect();
        let loc = |file_id, commit_lsn| RowLocation {
            file_id,
            row_pos: 7,
            commit_lsn,
        };
        let c = Cursor {
            lsn: 20,
            snapshot: 2,
            dictionary: [1; 32],
        };
        {
            let idx = LsmPkIndex::open(&db)?;
            idx.apply_batch(
                1,
                &[
                    IndexOp::Put(keys[0].clone(), loc(1, 10)),
                    IndexOp::Put(keys[1].clone(), loc(1, 20)),
                    IndexOp::Put(keys[2].clone(), loc(2, 10)),
                ],
                c,
                false,
            )?;
            let ops: Vec<_> = keys
                .iter()
                .cloned()
                .map(|key| IndexOp::CasUpdateByLsn {
                    key,
                    expected: loc(1, 10),
                    max_lsn: 10,
                    new_loc: loc(3, 10),
                })
                .collect();
            assert!(idx.apply_batch(1, &ops, c, false).is_err());
            idx.apply_batch(1, &ops[..1], c, false)?;
        }
        let idx = LsmPkIndex::open(&db)?;
        idx.export(&cp)?;
        let restored = LsmPkIndex::restore(&cp, &d.path().join("restored"))?;
        for i in [idx, restored] {
            assert_eq!(i.cursor(1)?, c);
            assert_eq!(
                i.get_batch(1, &keys)?,
                [Some(loc(3, 10)), Some(loc(1, 20)), Some(loc(2, 10)), None]
            );
            i.apply_batch(1, &[IndexOp::Delete(keys[0].clone())], c, false)?;
            assert_eq!(i.get_batch(1, &keys)?[0], None);
        }
        Ok(())
    }

    #[test]
    fn interrupted_rebuild_never_exposes_partial_generation() -> Result<()> {
        let dir = tempfile::tempdir().or_raise(|| IndexError::new("create test directory"))?;
        let key = EncodedPk::default().i32(3);
        let loc = RowLocation {
            file_id: 2,
            row_pos: 3,
            commit_lsn: 4,
        };
        let cursor = Cursor {
            lsn: 4,
            snapshot: 5,
            dictionary: [7; 32],
        };
        {
            let index = LsmPkIndex::open(dir.path())?;
            index.apply_batch(1, &[IndexOp::Put(key.clone(), loc)], cursor, false)?;
            assert!(
                index
                    .rebuild(1, Cursor::default(), &mut |emit| {
                        for i in 0..2048 {
                            emit(EncodedPk(vec![0; 2048]).i32(i), loc)?;
                        }
                        exn::bail!(IndexError::new("abort after two batches"))
                    })
                    .is_err()
            );
        }
        let index = LsmPkIndex::open(dir.path())?;
        assert_eq!(index.cursor(1)?, cursor);
        assert_eq!(index.get_batch(1, std::slice::from_ref(&key))?, [Some(loc)]);
        index.apply_batch(1, &[], Cursor::default(), true)?;
        assert_eq!(
            index.get_batch(1, &[key, EncodedPk(vec![0; 2048]).i32(0)])?,
            [None, None]
        );
        assert_eq!(index.metrics().sst_count, 0);
        Ok(())
    }

    #[test]
    fn budgeted_executor_serializes_rebuilds() -> Result<()> {
        let dir = tempfile::tempdir().or_raise(|| IndexError::new("create test directory"))?;
        let budget = IndexBudget {
            write_buffer_bytes: 8 << 20,
            max_memtables: 8,
            ..Default::default()
        };
        assert!(
            LsmPkIndex::open_with_budget(
                dir.path(),
                IndexBudget {
                    max_memtables: 4,
                    ..budget
                }
            )
            .is_err()
        );
        let idx = Arc::new(LsmPkIndex::open_with_budget(dir.path(), budget)?);
        let lane = IndexExecutor::new(idx.clone(), 8)?;
        let jobs: Vec<_> = (1..=4)
            .map(|t| {
                let worker = lane.clone();
                std::thread::spawn(move || {
                    worker.submit(move |index| {
                        index.rebuild(
                            t,
                            Cursor {
                                lsn: 1,
                                ..Default::default()
                            },
                            &mut |emit| {
                                for i in 0..3000 {
                                    emit(
                                        EncodedPk(vec![0; 1024]).i32(i),
                                        RowLocation {
                                            file_id: t,
                                            row_pos: i as u32,
                                            commit_lsn: 1,
                                        },
                                    )?;
                                }
                                Ok(())
                            },
                        )
                    })
                })
            })
            .collect();
        for job in jobs {
            job.join()
                .unwrap()?
                .recv()
                .or_raise(|| IndexError::new("receive index job result"))??;
        }
        for t in 1..=4 {
            assert_eq!(idx.cursor(t)?.lsn, 1);
        }
        assert!(idx.write_buffer_size() <= budget.write_buffer_bytes);
        Ok(())
    }

    #[test]
    fn oversized_apply_batch_chunks_atomically_within_write_buffer_budget() -> Result<()> {
        let dir = tempfile::tempdir().or_raise(|| IndexError::new("create test directory"))?;
        let budget = IndexBudget {
            cache_bytes: 4 << 20,
            write_buffer_bytes: 8 << 20,
            max_memtables: 8,
            l0_stall: 16,
            l0_halt: 32,
        };
        let idx = LsmPkIndex::open_with_budget(dir.path(), budget)?;
        let kept = EncodedPk::default().i32(1);
        let removed = EncodedPk::default().i32(2);
        let loc1 = RowLocation {
            file_id: 1,
            row_pos: 1,
            commit_lsn: 10,
        };
        idx.apply_batch(
            1,
            &[
                IndexOp::Put(kept.clone(), loc1),
                IndexOp::Put(removed.clone(), loc1),
            ],
            Cursor {
                lsn: 10,
                snapshot: 1,
                dictionary: [1; 32],
            },
            false,
        )?;
        let loc2 = RowLocation {
            file_id: 2,
            row_pos: 2,
            commit_lsn: 20,
        };
        let mut ops = Vec::with_capacity(5002);
        ops.push(IndexOp::Delete(removed.clone()));
        for i in 0..5000 {
            ops.push(IndexOp::Put(EncodedPk(vec![b'k'; 2048]).i32(i), loc2));
        }
        let c2 = Cursor {
            lsn: 20,
            snapshot: 2,
            dictionary: [2; 32],
        };
        idx.apply_batch(1, &ops, c2, false)?;
        assert_eq!(idx.cursor(1)?, c2);
        assert_eq!(
            idx.get_batch(
                1,
                &[
                    kept,
                    removed,
                    EncodedPk(vec![b'k'; 2048]).i32(0),
                    EncodedPk(vec![b'k'; 2048]).i32(4999)
                ]
            )?,
            [Some(loc1), None, Some(loc2), Some(loc2)]
        );
        assert!(idx.write_buffer_size() <= budget.write_buffer_bytes);
        Ok(())
    }

    #[test]
    fn leveled_compaction_drops_tombstones_and_bounds_l0() -> Result<()> {
        let dir = tempfile::tempdir().or_raise(|| IndexError::new("create test directory"))?;
        let budget = IndexBudget {
            cache_bytes: 2 << 20,
            write_buffer_bytes: 2 << 20,
            max_memtables: 8,
            l0_stall: 8,
            l0_halt: 16,
        };
        let mut expected = BTreeMap::new();
        {
            let idx = LsmPkIndex::open_with_budget(dir.path(), budget)?;
            for batch in 1u64..=24 {
                let mut ops = Vec::new();
                for k in 0..50 {
                    let id = ((batch as i32) * 17 + k * 7) % 120;
                    let pk = EncodedPk::default().i32(id);
                    if (batch + id as u64).is_multiple_of(3) {
                        ops.push(IndexOp::Delete(pk.clone()));
                        expected.remove(&pk);
                    } else {
                        let loc = RowLocation {
                            file_id: batch as u32,
                            row_pos: k as u32,
                            commit_lsn: batch * 10,
                        };
                        ops.push(IndexOp::Put(pk.clone(), loc));
                        expected.insert(pk, loc);
                    }
                }
                idx.apply_batch(
                    7,
                    &ops,
                    Cursor {
                        lsn: batch * 10,
                        snapshot: batch,
                        dictionary: [batch as u8; 32],
                    },
                    false,
                )?;
                assert!(idx.metrics().l0_count < budget.l0_stall);
            }
        }
        let reopened = LsmPkIndex::open_with_budget(dir.path(), budget)?;
        let mut visited = BTreeMap::new();
        reopened.visit(7, &mut |pk, loc| {
            assert!(visited.insert(pk, loc).is_none());
            Ok(())
        })?;
        assert_eq!(visited, expected);
        let probe: Vec<_> = (0..120).map(|i| EncodedPk::default().i32(i)).collect();
        let got = reopened.get_batch(7, &probe)?;
        for (pk, res) in probe.iter().zip(got) {
            assert_eq!(res, expected.get(pk).copied());
        }
        Ok(())
    }

    #[test]
    fn unsorted_rebuild_merges_into_clean_non_overlapping_levels() -> Result<()> {
        let dir = tempfile::tempdir().or_raise(|| IndexError::new("create test directory"))?;
        let budget = IndexBudget {
            cache_bytes: 1 << 20,
            write_buffer_bytes: 512 << 10,
            max_memtables: 8,
            l0_stall: 8,
            l0_halt: 16,
        };
        let idx = LsmPkIndex::open_with_budget(dir.path(), budget)?;
        let target_cursor = Cursor {
            lsn: 99,
            snapshot: 3,
            dictionary: [3; 32],
        };
        let mut expected = BTreeMap::new();
        idx.rebuild_if(1, Cursor::default(), target_cursor, &mut |emit| {
            // Emit keys in reverse order with padding to force multiple overlapping chunks.
            for i in (0..1500).rev() {
                let pk = EncodedPk::default().i32(i).utf8(&"x".repeat(400));
                let loc = RowLocation {
                    file_id: 1,
                    row_pos: i as u32,
                    commit_lsn: 99,
                };
                expected.insert(pk.clone(), loc);
                emit(pk, loc)?;
            }
            Ok(())
        })?;
        assert_eq!(idx.cursor(1)?, target_cursor);
        assert_eq!(idx.metrics().l0_count, 0);
        let mut visited = Vec::new();
        idx.visit(1, &mut |pk, loc| {
            visited.push((pk, loc));
            Ok(())
        })?;
        let expected_vec: Vec<_> = expected.into_iter().collect();
        assert_eq!(visited, expected_vec);
        Ok(())
    }

    #[test]
    fn cache_memory_ceiling_is_strictly_enforced() -> Result<()> {
        let dir = tempfile::tempdir().or_raise(|| IndexError::new("create test directory"))?;
        let budget = IndexBudget {
            cache_bytes: 128 << 10,
            write_buffer_bytes: 1 << 20,
            max_memtables: 8,
            l0_stall: 8,
            l0_halt: 16,
        };
        let idx = LsmPkIndex::open_with_budget(dir.path(), budget)?;
        let mut ops = Vec::new();
        for i in 0..1000 {
            ops.push(IndexOp::Put(
                EncodedPk::default().i32(i).utf8(&"p".repeat(512)),
                RowLocation {
                    file_id: 1,
                    row_pos: i as u32,
                    commit_lsn: 1,
                },
            ));
        }
        idx.apply_batch(
            1,
            &ops,
            Cursor {
                lsn: 1,
                snapshot: 1,
                dictionary: [0; 32],
            },
            false,
        )?;
        let probes: Vec<_> = (0..1000)
            .map(|i| EncodedPk::default().i32(i).utf8(&"p".repeat(512)))
            .collect();
        let results = idx.get_batch(1, &probes)?;
        assert_eq!(results.iter().filter(|r| r.is_some()).count(), 1000);
        let metrics = idx.metrics();
        assert!(
            metrics.cache_bytes_used() <= budget.cache_bytes as usize,
            "cache {} exceeded ceiling {}",
            metrics.cache_bytes_used(),
            budget.cache_bytes
        );
        Ok(())
    }

    #[test]
    fn orphan_files_swept_and_corruption_detected_on_reopen() -> Result<()> {
        let dir = tempfile::tempdir().or_raise(|| IndexError::new("create test directory"))?;
        let key = EncodedPk::default().i32(42);
        let loc = RowLocation {
            file_id: 5,
            row_pos: 9,
            commit_lsn: 11,
        };
        {
            let idx = LsmPkIndex::open(dir.path())?;
            idx.apply_batch(
                1,
                &[IndexOp::Put(key.clone(), loc)],
                Cursor {
                    lsn: 11,
                    snapshot: 1,
                    dictionary: [2; 32],
                },
                false,
            )?;
        }
        // Plant orphan SST and temp files simulating a crash mid-flush.
        let orphan_sst = dir.path().join("0000000000009999.sst");
        let orphan_tmp = dir.path().join("MANIFEST.tmp");
        std::fs::write(&orphan_sst, b"garbage").unwrap();
        std::fs::write(&orphan_tmp, b"partial").unwrap();

        {
            let idx = LsmPkIndex::open(dir.path())?;
            assert!(!orphan_sst.exists());
            assert!(!orphan_tmp.exists());
            assert_eq!(idx.get_batch(1, std::slice::from_ref(&key))?, [Some(loc)]);
        }

        // Flip a byte in MANIFEST and verify CRC rejection.
        let manifest_path = dir.path().join("MANIFEST");
        let mut bytes = std::fs::read(&manifest_path).unwrap();
        bytes[10] ^= 0x55;
        std::fs::write(&manifest_path, &bytes).unwrap();
        assert!(LsmPkIndex::open(dir.path()).is_err());
        Ok(())
    }

    #[test]
    fn concurrent_readers_observe_atomic_generation_switches() -> Result<()> {
        let dir = tempfile::tempdir().or_raise(|| IndexError::new("create test directory"))?;
        let idx = Arc::new(LsmPkIndex::open(dir.path())?);
        let key = EncodedPk::default().i32(1);
        idx.apply_batch(
            1,
            &[IndexOp::Put(
                key.clone(),
                RowLocation {
                    file_id: 1,
                    row_pos: 1,
                    commit_lsn: 1,
                },
            )],
            Cursor {
                lsn: 1,
                snapshot: 1,
                dictionary: [1; 32],
            },
            false,
        )?;

        let reader_idx = idx.clone();
        let reader_key = key.clone();
        let reader = std::thread::spawn(move || -> Result<()> {
            for _ in 0..2000 {
                let (cur, loc) = reader_idx.get_with_cursor(1, &reader_key)?;
                let loc = loc.expect("key always exists");
                assert_eq!(cur.lsn, loc.commit_lsn);
                assert_eq!(cur.snapshot, u64::from(loc.file_id));
            }
            Ok(())
        });

        for generation in 2u64..=30 {
            let cur = Cursor {
                lsn: generation,
                snapshot: generation,
                dictionary: [generation as u8; 32],
            };
            let loc = RowLocation {
                file_id: generation as u32,
                row_pos: generation as u32,
                commit_lsn: generation,
            };
            idx.rebuild(1, cur, &mut |emit| emit(key.clone(), loc))?;
        }
        reader.join().unwrap()?;
        Ok(())
    }

    #[test]
    fn exclusive_lock_rejects_concurrent_open() -> Result<()> {
        let dir = tempfile::tempdir().or_raise(|| IndexError::new("create test directory"))?;
        let first = LsmPkIndex::open(dir.path())?;
        assert!(LsmPkIndex::open(dir.path()).is_err());
        drop(first);
        let _reopened = LsmPkIndex::open(dir.path())?;
        Ok(())
    }

    #[test]
    fn spill_store_multi_run_compaction_and_instant_drop() -> Result<()> {
        let dir = tempfile::tempdir().or_raise(|| IndexError::new("create test directory"))?;
        let store = SpillStore::open(dir.path(), 512 << 10)?;
        let mut expected = BTreeMap::new();
        for run in 0u32..12 {
            let mut batch = BTreeMap::new();
            for i in 0u32..100 {
                let id = (run * 31 + i * 3) % 250;
                let pk = EncodedPk::default().i32(id as i32).0;
                let mut ptr = [0u8; 20];
                ptr[..4].copy_from_slice(&run.to_le_bytes());
                ptr[4..8].copy_from_slice(&id.to_le_bytes());
                batch.insert(pk.clone(), ptr);
                expected.insert(pk, ptr);
            }
            store.write_sorted_run(1, batch.iter().map(|(k, v)| (k.as_slice(), *v)))?;
        }
        assert_eq!(store.total_live_keys()?, expected.len());
        let mut visited = BTreeMap::new();
        store.visit_scope(1, |k, v| {
            assert!(visited.insert(k.to_vec(), v).is_none());
            Ok(())
        })?;
        assert_eq!(visited, expected);
        for (k, v) in &expected {
            assert_eq!(store.get(1, k)?, Some(*v));
        }
        store.drop_scope(1);
        assert!(store.scope_is_empty(1));
        assert_eq!(store.total_live_keys()?, 0);
        assert!(store.cache_bytes_used() <= 512 << 10);
        Ok(())
    }

    #[test]
    fn corrupt_sst_data_block_crc_is_detected() -> Result<()> {
        let dir = tempfile::tempdir().or_raise(|| IndexError::new("create test directory"))?;
        let key = EncodedPk::default().i32(7);
        let loc = RowLocation {
            file_id: 1,
            row_pos: 2,
            commit_lsn: 3,
        };
        {
            let idx = LsmPkIndex::open(dir.path())?;
            idx.apply_batch(
                1,
                &[IndexOp::Put(key.clone(), loc)],
                Cursor {
                    lsn: 3,
                    snapshot: 1,
                    dictionary: [0; 32],
                },
                false,
            )?;
        }
        let sst_file = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(std::result::Result::ok)
            .map(|e| e.path())
            .find(|p| p.extension().and_then(|s| s.to_str()) == Some("sst"))
            .expect("live sst file");
        let mut bytes = std::fs::read(&sst_file).unwrap();
        // Corrupt byte 0 inside the first data block payload.
        bytes[0] ^= 0xff;
        std::fs::write(&sst_file, &bytes).unwrap();

        let idx = LsmPkIndex::open(dir.path())?;
        assert!(idx.get_batch(1, std::slice::from_ref(&key)).is_err());
        assert!(idx.visit(1, &mut |_, _| Ok(())).is_err());
        Ok(())
    }

    #[test]
    fn restore_supports_legacy_pbi1_format() -> Result<()> {
        use std::io::Write;
        let dir = tempfile::tempdir().or_raise(|| IndexError::new("create test directory"))?;
        let cp = dir.path().join("legacy.pbi1");
        let key = EncodedPk::default().i32(123);
        let loc = RowLocation {
            file_id: 9,
            row_pos: 4,
            commit_lsn: 55,
        };
        {
            let mut f = std::fs::File::create(&cp).unwrap();
            f.write_all(b"PBI1").unwrap();
            // Meta section: table 2 -> (lsn=55, snapshot=3) in 16-byte PBI1 format.
            f.write_all(&4u16.to_be_bytes()).unwrap();
            f.write_all(&2u32.to_be_bytes()).unwrap();
            f.write_all(&55u64.to_be_bytes()).unwrap();
            f.write_all(&3u64.to_be_bytes()).unwrap();
            f.write_all(&0u16.to_be_bytes()).unwrap();
            // Rows section: table 2 || key -> loc.
            let full_key = key.prefixed(2);
            f.write_all(&(full_key.len() as u16).to_be_bytes()).unwrap();
            f.write_all(&full_key).unwrap();
            f.write_all(&loc.encode()).unwrap();
            f.write_all(&0u16.to_be_bytes()).unwrap();
            f.sync_all().unwrap();
        }
        let restored = LsmPkIndex::restore(&cp, &dir.path().join("restored"))?;
        assert_eq!(
            restored.cursor(2)?,
            Cursor {
                lsn: 55,
                snapshot: 3,
                dictionary: [0; 32],
            }
        );
        assert_eq!(restored.get_batch(2, &[key])?, [Some(loc)]);
        Ok(())
    }

    #[test]
    fn tombstone_shadows_older_level_and_survives_reopen() -> Result<()> {
        let dir = tempfile::tempdir().or_raise(|| IndexError::new("create test directory"))?;
        let budget = IndexBudget {
            cache_bytes: 1 << 20,
            write_buffer_bytes: 1 << 20,
            max_memtables: 8,
            l0_stall: 8,
            l0_halt: 16,
        };
        let target = EncodedPk::default().i32(10);
        let loc = RowLocation {
            file_id: 1,
            row_pos: 1,
            commit_lsn: 1,
        };
        {
            let idx = LsmPkIndex::open_with_budget(dir.path(), budget)?;
            // Seed L1 via rebuild.
            idx.rebuild(
                1,
                Cursor {
                    lsn: 1,
                    snapshot: 1,
                    dictionary: [1; 32],
                },
                &mut |emit| {
                    for i in 0..32 {
                        emit(EncodedPk::default().i32(i), loc)?;
                    }
                    Ok(())
                },
            )?;
            // Delete key 10 in L0 (shadowing L1) without triggering compaction yet.
            idx.apply_batch(
                1,
                &[IndexOp::Delete(target.clone())],
                Cursor {
                    lsn: 2,
                    snapshot: 2,
                    dictionary: [1; 32],
                },
                false,
            )?;
            assert_eq!(idx.get_batch(1, std::slice::from_ref(&target))?, [None]);
        }
        let reopened = LsmPkIndex::open_with_budget(dir.path(), budget)?;
        assert_eq!(
            reopened.get_batch(1, std::slice::from_ref(&target))?,
            [None]
        );
        let mut count = 0usize;
        reopened.visit(1, &mut |pk, _| {
            assert_ne!(pk, target);
            count += 1;
            Ok(())
        })?;
        assert_eq!(count, 31);
        Ok(())
    }

    #[test]
    fn streaming_apply_exceeds_write_buffer_budget_with_puts_deletes_and_resets() -> Result<()> {
        let dir = tempfile::tempdir().or_raise(|| IndexError::new("create test directory"))?;
        let budget = IndexBudget {
            cache_bytes: 1 << 20,
            write_buffer_bytes: 1 << 20,
            max_memtables: 8,
            l0_stall: 8,
            l0_halt: 16,
        };
        let total = 20_000i32;
        {
            let idx = LsmPkIndex::open_with_budget(dir.path(), budget)?;
            assert!(idx.supports_streaming_apply());
            // Stream 20k puts (~1.5 MiB > 512 KiB write buffer) in unsorted chunks.
            idx.apply_stream(
                1,
                Cursor {
                    lsn: 10,
                    snapshot: 1,
                    dictionary: [1; 32],
                },
                false,
                &mut |emit| {
                    for i in (0..total).rev() {
                        emit(IndexOp::Put(
                            EncodedPk::default().i32(i),
                            RowLocation {
                                file_id: 1,
                                row_pos: i as u32,
                                commit_lsn: 10,
                            },
                        ))?;
                    }
                    Ok(())
                },
            )?;
            assert_eq!(idx.write_buffer_size(), 0);
            // Stream deletes for even keys + updates for odd keys (overlapping chunks).
            idx.apply_stream(
                1,
                Cursor {
                    lsn: 20,
                    snapshot: 2,
                    dictionary: [2; 32],
                },
                false,
                &mut |emit| {
                    for i in (0..total).step_by(2) {
                        emit(IndexOp::Delete(EncodedPk::default().i32(i)))?;
                    }
                    for i in (1..total).step_by(2) {
                        emit(IndexOp::Put(
                            EncodedPk::default().i32(i),
                            RowLocation {
                                file_id: 2,
                                row_pos: i as u32,
                                commit_lsn: 20,
                            },
                        ))?;
                    }
                    Ok(())
                },
            )?;
        }
        let reopened = LsmPkIndex::open_with_budget(dir.path(), budget)?;
        let probe_even = EncodedPk::default().i32(100);
        let probe_odd = EncodedPk::default().i32(101);
        assert_eq!(
            reopened.get_batch(1, &[probe_even, probe_odd])?,
            [
                None,
                Some(RowLocation {
                    file_id: 2,
                    row_pos: 101,
                    commit_lsn: 20,
                })
            ]
        );
        let mut live = 0usize;
        reopened.visit(1, &mut |_, loc| {
            assert_eq!(loc.file_id, 2);
            live += 1;
            Ok(())
        })?;
        assert_eq!(live, (total / 2) as usize);

        // Reset stream with an overwritten delete must leave only surviving keys.
        reopened.apply_stream(
            1,
            Cursor {
                lsn: 30,
                snapshot: 3,
                dictionary: [3; 32],
            },
            true,
            &mut |emit| {
                emit(IndexOp::Put(
                    EncodedPk::default().i32(7),
                    RowLocation {
                        file_id: 3,
                        row_pos: 0,
                        commit_lsn: 30,
                    },
                ))?;
                emit(IndexOp::Delete(EncodedPk::default().i32(7)))?;
                emit(IndexOp::Put(
                    EncodedPk::default().i32(9),
                    RowLocation {
                        file_id: 3,
                        row_pos: 1,
                        commit_lsn: 30,
                    },
                ))?;
                Ok(())
            },
        )?;
        let mut after_reset = Vec::new();
        reopened.visit(1, &mut |pk, loc| {
            after_reset.push((pk, loc.file_id));
            Ok(())
        })?;
        assert_eq!(after_reset, vec![(EncodedPk::default().i32(9), 3)]);
        Ok(())
    }

    #[test]
    fn streaming_apply_folds_intermediate_runs_and_bounds_sst_files_and_l0() -> Result<()> {
        let dir = tempfile::tempdir().or_raise(|| IndexError::new("create test directory"))?;
        // 512 KiB write buffer -> 256 KiB chunk_limit. Emitting 40+ chunks of ascending keys
        // would leave 40+ open SSTs and L0 fragments without bounded-fan-in tiered folding.
        let budget = IndexBudget {
            cache_bytes: 1 << 20,
            write_buffer_bytes: 512 << 10,
            max_memtables: 8,
            l0_stall: 8,
            l0_halt: 16,
        };
        let idx = LsmPkIndex::open_with_budget(dir.path(), budget)?;
        let count_sst_files = || -> usize {
            std::fs::read_dir(dir.path())
                .unwrap()
                .filter_map(|e| e.ok())
                .filter(|e| {
                    let name = e.file_name();
                    let name = name.to_string_lossy();
                    name.ends_with(".sst") || name.ends_with(".sst.tmp")
                })
                .count()
        };

        let mut max_live_ssts = 0usize;
        let pad = "a".repeat(512);
        // 20,000 keys * (516 + 64) = ~11.6 MiB => ~45 chunk flushes (>= 5x fan-in of 8).
        let total = 20_000i32;
        idx.apply_stream(
            1,
            Cursor {
                lsn: 10,
                snapshot: 1,
                dictionary: [1; 32],
            },
            false,
            &mut |emit| {
                for i in 0..total {
                    if i % 1000 == 0 {
                        max_live_ssts = max_live_ssts.max(count_sst_files());
                    }
                    emit(IndexOp::Put(
                        EncodedPk::default().i32(i).utf8(&pad),
                        RowLocation {
                            file_id: 1,
                            row_pos: i as u32,
                            commit_lsn: 10,
                        },
                    ))?;
                }
                Ok(())
            },
        )?;
        // Tiered folding must retire intermediate runs mid-stream so open SST count stays
        // well below the ~45 flushed chunks, and final L0 stays compacted/bounded.
        assert!(
            max_live_ssts <= 20,
            "expected bounded intermediate SSTs during stream, saw peak {max_live_ssts}"
        );
        assert!(
            idx.metrics().l0_count < budget.l0_stall,
            "expected bounded L0 count, saw {}",
            idx.metrics().l0_count
        );
        let mut live = 0i32;
        idx.visit(1, &mut |_, _| {
            live += 1;
            Ok(())
        })?;
        assert_eq!(live, total);
        Ok(())
    }

    #[test]
    fn streaming_apply_cas_cross_chunk_tombstone_masking_error_rollback_and_empty() -> Result<()> {
        let dir = tempfile::tempdir().or_raise(|| IndexError::new("create test directory"))?;
        let budget = IndexBudget {
            cache_bytes: 1 << 20,
            write_buffer_bytes: 512 << 10,
            max_memtables: 8,
            l0_stall: 8,
            l0_halt: 16,
        };
        let idx = LsmPkIndex::open_with_budget(dir.path(), budget)?;
        let k_old = EncodedPk::default().i32(1);
        let k_masked = EncodedPk::default().i32(2);
        let k_new = EncodedPk::default().i32(3);
        let loc1 = RowLocation {
            file_id: 1,
            row_pos: 1,
            commit_lsn: 10,
        };
        let loc2 = RowLocation {
            file_id: 2,
            row_pos: 2,
            commit_lsn: 20,
        };
        let loc3 = RowLocation {
            file_id: 3,
            row_pos: 3,
            commit_lsn: 30,
        };
        let c1 = Cursor {
            lsn: 10,
            snapshot: 1,
            dictionary: [1; 32],
        };
        idx.apply_batch(
            1,
            &[
                IndexOp::Put(k_old.clone(), loc1),
                IndexOp::Put(k_masked.clone(), loc1),
            ],
            c1,
            false,
        )?;
        let baseline_ssts = idx.metrics().sst_count;

        // 1. Delete k_masked in chunk 0, flush past multiple chunks, then CAS on k_masked must
        // fail because the flushed tombstone shadows old_tv; error must leave zero orphan files.
        let pad = "p".repeat(1024);
        let err = idx.apply_stream(
            1,
            Cursor {
                lsn: 20,
                snapshot: 2,
                dictionary: [2; 32],
            },
            false,
            &mut |emit| {
                emit(IndexOp::Delete(k_masked.clone()))?;
                for i in 100..600 {
                    emit(IndexOp::Put(EncodedPk::default().i32(i).utf8(&pad), loc2))?;
                }
                emit(IndexOp::CasUpdateByLsn {
                    key: k_masked.clone(),
                    expected: loc1,
                    max_lsn: 10,
                    new_loc: loc2,
                })
            },
        );
        assert!(err.is_err());
        assert_eq!(idx.cursor(1)?, c1);
        assert_eq!(
            idx.get_batch(1, &[k_old.clone(), k_masked.clone()])?,
            [Some(loc1), Some(loc1)]
        );
        let disk_ssts = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                let n = e.file_name();
                let n = n.to_string_lossy();
                n.ends_with(".sst") || n.ends_with(".sst.tmp")
            })
            .count();
        assert_eq!(disk_ssts, baseline_ssts);

        // 2. Successful cross-chunk CAS: Put k_new in chunk 0, flush multiple chunks (including
        // tier fold), then CasUpdateByLsn on k_new (from flushed tier) and k_old (from old_tv).
        idx.apply_stream(
            1,
            Cursor {
                lsn: 30,
                snapshot: 3,
                dictionary: [3; 32],
            },
            false,
            &mut |emit| {
                emit(IndexOp::Put(k_new.clone(), loc2))?;
                for i in 1000..4000 {
                    emit(IndexOp::Put(EncodedPk::default().i32(i).utf8(&pad), loc2))?;
                }
                emit(IndexOp::CasUpdateByLsn {
                    key: k_new.clone(),
                    expected: loc2,
                    max_lsn: 20,
                    new_loc: loc3,
                })?;
                emit(IndexOp::CasUpdateByLsn {
                    key: k_old.clone(),
                    expected: loc1,
                    max_lsn: 10,
                    new_loc: loc3,
                })
            },
        )?;
        assert_eq!(
            idx.get_batch(1, &[k_old.clone(), k_new.clone()])?,
            [Some(loc3), Some(loc3)]
        );

        // 3. Empty non-reset stream advances cursor without losing rows; empty reset clears table.
        let c4 = Cursor {
            lsn: 40,
            snapshot: 4,
            dictionary: [4; 32],
        };
        idx.apply_stream(1, c4, false, &mut |_| Ok(()))?;
        assert_eq!(idx.cursor(1)?, c4);
        assert_eq!(
            idx.get_batch(1, std::slice::from_ref(&k_old))?,
            [Some(loc3)]
        );

        let c5 = Cursor {
            lsn: 50,
            snapshot: 5,
            dictionary: [5; 32],
        };
        idx.apply_stream(1, c5, true, &mut |_| Ok(()))?;
        assert_eq!(idx.cursor(1)?, c5);
        assert_eq!(idx.metrics().sst_count, 0);
        assert_eq!(idx.get_batch(1, &[k_old, k_new])?, [None, None]);
        Ok(())
    }
}
