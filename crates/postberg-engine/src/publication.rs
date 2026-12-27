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

//! Upload workers see only immutable batches. All parent-dependent work
//! (delete masks, manifests, index installation) stays with the coordinator.
use std::collections::VecDeque;
use std::fs::File;
use std::io::BufReader;
use std::io::BufWriter;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::sync::Mutex;

use exn::ResultExt;

use crate::checkpoint::Binding;
use crate::checkpoint::Checkpoint;
use crate::checkpoint::Outcome;
use crate::checkpoint::Proposal;
use crate::error::failure;
use crate::error::from_exn;
use crate::error::to_index;
use crate::*;

// Only independent, running phases can wake another job. Retained
// results may depend on the very predecessor trying to acquire space.
#[derive(Default, Debug, PartialEq)]
enum Holder {
    #[default]
    Retained,
    Worker,
    Sizing,
    Replay,
}
#[derive(Default, Debug)]
pub struct Credits {
    bytes: usize,
    holder: Holder,
}
#[cfg(test)]
pub(crate) static TEST_CEILING: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);
// Test availability and park under the same lock as release. These are
// dedicated blocking workers, never futures on the replication runtime.
struct Ledger {
    used: usize,
    workers: usize,
    sizing: usize,
    replays: usize,
    waiting: usize,
}
impl Ledger {
    fn available(&self) -> usize {
        Credits::ceiling().saturating_sub(self.used)
    }

    fn charge(&mut self, bytes: usize) -> Result<()> {
        ensure!(
            bytes <= self.available(),
            EngineError::new(format!(
                "publication memory budget exhausted, requested {bytes} bytes"
            ))
        );
        self.used += bytes;
        Ok(())
    }
}
static LEDGER: std::sync::Mutex<Ledger> = std::sync::Mutex::new(Ledger {
    used: 0,
    workers: 0,
    sizing: 0,
    replays: 0,
    waiting: 0,
});
static SPACE: std::sync::Condvar = std::sync::Condvar::new();
impl Credits {
    pub(crate) fn ceiling() -> usize {
        #[cfg(test)]
        if let n @ 1.. = TEST_CEILING.load(std::sync::atomic::Ordering::Relaxed) {
            return n;
        }
        memory_budget().ceiling
    }
    pub(crate) fn absorb(&mut self, mut other: Self) {
        debug_assert_eq!(other.holder, Holder::Retained);
        self.bytes += std::mem::take(&mut other.bytes);
    }
    pub fn available() -> usize {
        LEDGER.lock().unwrap().available()
    }
    pub fn bytes(&self) -> usize {
        self.bytes
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.bytes == 0
    }
    // Metadata is bounded to 16 MiB on the wire. Cover JSON trees, the
    // serialized successor and response buffers for the entire operation.
    pub fn catalog() -> Result<Self> {
        Self::reserve(memory_budget().catalog)
    }

    pub fn reserve(bytes: usize) -> Result<Self> {
        let mut credits = Self::default();
        credits.grow(bytes)?;
        Ok(credits)
    }
    pub fn grow(&mut self, bytes: usize) -> Result<()> {
        LEDGER.lock().unwrap().charge(bytes)?;
        self.bytes += bytes;
        Ok(())
    }

    // Check the frame plus mutation allowance and charge the frame under
    // one lock. Never join a publication while holding a replay lease.
    pub fn replay(bytes: usize, allowance: usize, wait: bool) -> Result<Option<Self>> {
        let mut ledger = LEDGER.lock().unwrap();
        let needed = bytes.saturating_add(allowance);
        if wait {
            ledger = SPACE
                .wait_while(ledger, |l| {
                    (l.workers != 0 || l.sizing != 0 || l.replays != 0) && l.available() < needed
                })
                .unwrap();
        } else if needed > ledger.available() {
            return Ok(None);
        }
        ledger.charge(bytes)?;
        ledger.replays += 1;
        Ok(Some(Self {
            bytes,
            holder: Holder::Replay,
        }))
    }

    // Return excess decode space without releasing the replay guard.
    // Small wire values can expand into wider typed slots.
    pub(crate) fn resize_scratch(&mut self, live: usize) -> Result<()> {
        debug_assert_eq!(self.holder, Holder::Replay);
        if live > self.bytes {
            return self.grow(live - self.bytes);
        }
        drop(self.split(self.bytes - live)?);
        Ok(())
    }

    // Called inside replay. Only admitted workers can independently free
    // space here. Waiting on another applicant or our own replay would
    // deadlock. Test and charge under the same lock as worker admission.
    pub(crate) fn point_read(
        bytes: usize,
        spill: &mut dyn FnMut() -> Result<bool>,
    ) -> Result<Self> {
        let mut ledger = LEDGER.lock().unwrap();
        // Spill outside the lock: writing the overlay itself uses credits.
        // Recheck after each spill under the worker admission lock.
        while ledger.available() < bytes {
            drop(ledger);
            let reclaimed = spill()?;
            ledger = LEDGER.lock().unwrap();
            if !reclaimed {
                break;
            }
        }
        ledger.waiting += 1;
        while ledger.workers != 0 && ledger.available() < bytes {
            ledger = SPACE.wait(ledger).unwrap();
        }
        ledger.waiting -= 1;
        ledger.charge(bytes)?;
        Ok(Self {
            bytes,
            holder: Holder::Retained,
        })
    }

    pub fn waiting_workers() -> usize {
        LEDGER.lock().unwrap().waiting
    }

    fn sizing() -> Self {
        LEDGER.lock().unwrap().sizing += 1;
        Self {
            bytes: 0,
            holder: Holder::Sizing,
        }
    }

    pub(crate) fn worker(bytes: usize) -> Result<Self> {
        Self::default().admit(bytes)
    }

    fn admit(mut self, bytes: usize) -> Result<Self> {
        let headroom = memory_budget().overlay + memory_budget().ceiling / 16;
        let mut ledger = LEDGER.lock().unwrap();
        // Sizing is runnable, a parked applicant isn't. Transition before
        // waiting so two jobs never count one another as sources of space.
        if self.holder == Holder::Sizing {
            ledger.sizing -= 1;
            self.holder = Holder::Retained;
            SPACE.notify_all();
        }
        ledger.waiting += 1;
        while ((ledger.workers != 0 || ledger.replays != 0)
            && ledger.available() < bytes.saturating_add(headroom))
            || (ledger.sizing != 0 && ledger.available() < bytes)
        {
            ledger = SPACE.wait(ledger).unwrap();
        }
        ledger.waiting -= 1;
        ledger.charge(bytes)?;
        ledger.workers += 1;
        self.bytes = bytes;
        self.holder = Holder::Worker;
        Ok(self)
    }

    // Transfer the retained part of a completed job without a second
    // reservation. It can outlive the worker and is no longer runnable.
    pub(crate) fn split(&mut self, bytes: usize) -> Result<Self> {
        self.bytes = self
            .bytes
            .checked_sub(bytes)
            .ok_or_raise(|| EngineError::new("worker reservation exceeded"))?;
        Ok(Self {
            bytes,
            holder: Holder::Retained,
        })
    }
}
impl Drop for Credits {
    fn drop(&mut self) {
        if self.bytes == 0 && self.holder == Holder::Retained {
            return;
        }
        let mut ledger = LEDGER.lock().unwrap();
        ledger.used -= self.bytes;
        match self.holder {
            Holder::Retained => {}
            Holder::Worker => ledger.workers -= 1,
            Holder::Sizing => ledger.sizing -= 1,
            Holder::Replay => ledger.replays -= 1,
        }
        drop(ledger);
        SPACE.notify_all();
    }
}
pub(crate) enum PublicationKind {
    Replace(Option<Box<Moves>>),
    Overwrite { reset: bool, deletes: Credits },
}
pub struct FrozenBatch {
    pub schema_generation: u32,
    pub reset_generation: u64,
    pub field_id_map: Vec<i32>,
    pub predecessor_batch_id: u64,
    pub successor_batch_id: u64,
    pub end_lsn: u64,
    pub truncate: bool,
    relation: Relation,
    rows: std::sync::RwLock<FrozenRows>,
    commits: Vec<u64>,
    cancellations: Vec<checkpoint::CancellationCertificate>,
    certificate_credits: Credits,
    schema_change: bool,
}
impl FrozenBatch {
    pub(crate) fn publish_view(&self, state: Arc<State>, credits: Credits) {
        let mut rows = self.rows.write().unwrap();
        if let FrozenRows::Staged(staged) = &mut *rows {
            staged.views.push((state, credits));
        }
    }
}
#[derive(Default)]
pub struct PublicationCoordinator {
    pub(crate) frozen: VecDeque<Arc<FrozenBatch>>,
    pub current_published_batch_id: u64,
    pub(crate) checkpoint: Option<(Arc<Checkpoint>, Binding)>,
}
impl PublicationCoordinator {
    #[expect(
        clippy::too_many_arguments,
        reason = "publication lookup passes explicit lease, catalog, and recovery inputs"
    )]
    pub(crate) fn lookup_row(
        &self,
        store: &dyn Store,
        base_state: &State,
        base_relation: &Relation,
        index: &dyn PkIndex,
        key: &EncodedPk,
        row: &PgTuple,
        spill: &mut dyn FnMut() -> Result<bool>,
    ) -> Result<crate::buffer::RowLookup> {
        use crate::buffer::RowLookup;
        let Some(front) = self.frozen.front() else {
            return Ok(RowLookup::Miss);
        };
        for batch in self.frozen.iter().rev() {
            let rows = batch.rows.read().unwrap();
            match &*rows {
                FrozenRows::Published(worker) => {
                    let Some(loc) = worker.try_indexed_location(key)? else {
                        return Ok(RowLookup::Deleted);
                    };
                    let (found, credits) =
                        point_row(store, &worker.state, &worker.relation, loc, key, row, spill)?;
                    return Ok(RowLookup::Present(found, credits));
                }
                FrozenRows::Pending(active) => match active.lookup_row(key)? {
                    RowLookup::Miss => {}
                    found => return Ok(found),
                },
                FrozenRows::Staged(staged) => {
                    if staged.deletes.position_of(key)?.is_some() {
                        return Ok(RowLookup::Deleted);
                    }
                    if let Some(chunk) = find_chunk(&staged.chunks, key)?
                        && let Some(pos) = chunk.keys.position_of(key)?
                    {
                        // The worker needs the write lock to install its successor
                        // and release its lease. Keep only the immutable file locator.
                        let path = chunk.file.path.clone();
                        let size = chunk.file.size;
                        drop(rows);
                        let credits = Credits::point_read(128 << 20, spill)?;
                        let data = store
                            .point(
                                &path,
                                size,
                                pos.try_into().map_err(failure)?,
                                &batch.field_id_map,
                            )
                            .map_err(from_exn)?;
                        let found = batch.relation.row(&data, 0).map_err(from_exn)?;
                        ensure!(
                            crate::key(&batch.relation, &found)? == *key,
                            EngineError::new("staged TOAST key mismatch")
                        );
                        return Ok(RowLookup::Present(found, credits));
                    }
                }
            }
            if batch.truncate {
                return Ok(RowLookup::Deleted);
            }
            if Arc::ptr_eq(batch, front) {
                // Read (cursor, location) while holding the front batch read lock
                // so the worker cannot switch the index to a generation whose
                // dictionary view is not yet visible, then drop the lock before
                // point_row (which may block on Credits::point_read).
                let (idx_cursor, loc) = index
                    .get_with_cursor(base_relation.id, key)
                    .map_err(from_exn)?;
                let matched = match &*rows {
                    FrozenRows::Staged(staged) => staged
                        .views
                        .iter()
                        .rev()
                        .find(|(s, _)| cursor(s) == idx_cursor)
                        .map(|(s, _)| Arc::clone(s)),
                    _ => None,
                };
                drop(rows);
                let Some(loc) = loc else {
                    return Ok(RowLookup::Deleted);
                };
                let (found, credits) = if let Some(view) = matched {
                    point_row(store, &view, base_relation, loc, key, row, spill)?
                } else {
                    ensure!(
                        cursor(base_state) == idx_cursor,
                        EngineError::new("stale TOAST index")
                    );
                    point_row(store, base_state, base_relation, loc, key, row, spill)?
                };
                return Ok(RowLookup::Present(found, credits));
            }
        }
        Ok(RowLookup::Miss)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "publication resolution passes explicit lease, catalog, and recovery inputs"
    )]
    pub(crate) fn resolve(
        &self,
        store: &dyn Store,
        base_state: &State,
        base_relation: &Relation,
        index: &dyn PkIndex,
        key: &EncodedPk,
        row: &PgTuple,
        spill: &mut dyn FnMut() -> Result<bool>,
    ) -> Result<Option<(PgTuple, Credits)>> {
        let Some(front) = self.frozen.front() else {
            return Ok(None);
        };
        for batch in self.frozen.iter().rev() {
            let rows = batch.rows.read().unwrap();
            match &*rows {
                FrozenRows::Published(worker) => {
                    return point_row(
                        store,
                        &worker.state,
                        &worker.relation,
                        worker.indexed_location(key)?,
                        key,
                        row,
                        spill,
                    )
                    .map(Some);
                }
                FrozenRows::Pending(active) => {
                    if let Some(row) = active.resolve(key)? {
                        return Ok(Some(row));
                    }
                }
                FrozenRows::Staged(staged) => {
                    ensure!(
                        staged.deletes.position_of(key)?.is_none(),
                        EngineError::new("TOAST after tombstone")
                    );
                    if let Some(chunk) = find_chunk(&staged.chunks, key)?
                        && let Some(pos) = chunk.keys.position_of(key)?
                    {
                        // The worker needs the write lock to install its successor
                        // and release its lease. Keep only the immutable file locator.
                        let path = chunk.file.path.clone();
                        let size = chunk.file.size;
                        drop(rows);
                        let credits = Credits::point_read(128 << 20, spill)?;
                        let data = store
                            .point(
                                &path,
                                size,
                                pos.try_into().map_err(failure)?,
                                &batch.field_id_map,
                            )
                            .map_err(from_exn)?;
                        let row = batch.relation.row(&data, 0).map_err(from_exn)?;
                        ensure!(
                            crate::key(&batch.relation, &row)? == *key,
                            EngineError::new("staged TOAST key mismatch")
                        );
                        return Ok(Some((row, credits)));
                    }
                }
            }
            ensure!(!batch.truncate, EngineError::new("TOAST across truncate"));
            if Arc::ptr_eq(batch, front) {
                // Read (cursor, location) while holding the front batch read lock
                // so the worker cannot switch the index to a generation whose
                // dictionary view is not yet visible, then drop the lock before
                // point_row (which may block on Credits::point_read).
                let (idx_cursor, loc) = index
                    .get_with_cursor(base_relation.id, key)
                    .map_err(from_exn)?;
                let matched = match &*rows {
                    FrozenRows::Staged(staged) => staged
                        .views
                        .iter()
                        .rev()
                        .find(|(s, _)| cursor(s) == idx_cursor)
                        .map(|(s, _)| Arc::clone(s)),
                    _ => None,
                };
                drop(rows);
                let loc = loc.ok_or_raise(|| EngineError::new("missing indexed TOAST row"))?;
                return if let Some(view) = matched {
                    point_row(store, &view, base_relation, loc, key, row, spill).map(Some)
                } else {
                    ensure!(
                        cursor(base_state) == idx_cursor,
                        EngineError::new("stale TOAST index")
                    );
                    point_row(store, base_state, base_relation, loc, key, row, spill).map(Some)
                };
            }
        }
        Ok(None)
    }
    fn predecessor(&self) -> u64 {
        self.frozen
            .back()
            .map_or(self.current_published_batch_id, |b| b.successor_batch_id)
    }
    fn validate(&self, batch: &Arc<FrozenBatch>) -> Result<()> {
        ensure!(
            batch.predecessor_batch_id == self.current_published_batch_id
                && self
                    .frozen
                    .front()
                    .is_some_and(|front| Arc::ptr_eq(front, batch)),
            EngineError::new("batch predecessor mismatch")
        );
        Ok(())
    }
}
pub struct Upload {
    policy: Option<postberg_iceberg::Retention>,
    exclusive_local: bool,
    commit: usize,
    deletes: usize,
    pub batch: Arc<FrozenBatch>,
    store: Arc<dyn Store>,
    pub(crate) checkpoint: Option<(Arc<Checkpoint>, Binding)>,
    spill_index: Option<crate::SpillPool>,
    variant_fields: std::collections::BTreeSet<i32>,
}
const KEY_CHUNK_MAX_KEYS: usize = 4096;
const KEY_CHUNK_MAX_BYTES: usize = 4 << 20;
const SPILLED_INDEX_MAX_ENTRIES: usize = 128;

struct SparseIndex {
    entries: Vec<(usize, u64)>,
    stride: usize,
}
impl SparseIndex {
    fn new(stride: usize) -> Self {
        Self {
            entries: Vec::new(),
            stride: stride.max(64),
        }
    }
    fn record(&mut self, pos: usize, offset: u64) {
        if !pos.is_multiple_of(self.stride) {
            return;
        }
        if self.entries.len() >= SPILLED_INDEX_MAX_ENTRIES {
            self.entries = self
                .entries
                .iter()
                .enumerate()
                .filter_map(|(i, &e)| (i % 2 == 0).then_some(e))
                .collect();
            self.stride = self.stride.saturating_mul(2);
            if !pos.is_multiple_of(self.stride) {
                return;
            }
        }
        self.entries.push((pos, offset));
    }
}
#[derive(Clone)]
struct SpilledKeyLog {
    file: Arc<Mutex<File>>,
    start_offset: u64,
    last_offset: u64,
    count: usize,
    /// Fixed-cap sparse `(row_pos, file_offset)` samples (<= 128 entries, <= 2 KiB, zero key
    /// bytes).
    index: Arc<Vec<(usize, u64)>>,
}
struct SharedKeyLogFile {
    file: Arc<Mutex<File>>,
    len: u64,
}
impl SharedKeyLogFile {
    fn new(pool: &crate::SpillPool) -> Result<Self> {
        let f = tempfile::tempfile_in(&pool.dir).map_err(failure)?;
        Ok(Self {
            file: Arc::new(Mutex::new(f)),
            len: 0,
        })
    }
    fn append_slice(&mut self, keys: &[EncodedPk]) -> Result<SpilledKeyLog> {
        let start_offset = self.len;
        let mut index = SparseIndex::new(keys.len() / SPILLED_INDEX_MAX_ENTRIES);
        let (mut last_offset, mut cur) = (start_offset, start_offset);
        {
            let mut f = self.file.lock().unwrap();
            f.seek(SeekFrom::Start(start_offset)).map_err(failure)?;
            let mut w = BufWriter::with_capacity(64 << 10, &mut *f);
            for (pos, pk) in keys.iter().enumerate() {
                index.record(pos, cur);
                last_offset = cur;
                cur += write_spilled_pk(&mut w, pk)?;
            }
            w.flush().map_err(failure)?;
        }
        self.len = cur;
        Ok(SpilledKeyLog {
            file: self.file.clone(),
            start_offset,
            last_offset,
            count: keys.len(),
            index: Arc::new(index.entries),
        })
    }
}
struct SpilledKeyWriter {
    writer: BufWriter<File>,
    offset: u64,
    last_offset: u64,
    count: usize,
    index: SparseIndex,
}
impl SpilledKeyWriter {
    fn new(pool: &crate::SpillPool) -> Result<Self> {
        let f = tempfile::tempfile_in(&pool.dir).map_err(failure)?;
        Ok(Self {
            writer: BufWriter::with_capacity(64 << 10, f),
            offset: 0,
            last_offset: 0,
            count: 0,
            index: SparseIndex::new(64),
        })
    }
    fn push(&mut self, pk: &EncodedPk) -> Result<()> {
        self.index.record(self.count, self.offset);
        self.last_offset = self.offset;
        self.offset += write_spilled_pk(&mut self.writer, pk)?;
        self.count += 1;
        Ok(())
    }
    fn finish(mut self) -> Result<SpilledKeyLog> {
        self.writer.flush().map_err(failure)?;
        let file = self
            .writer
            .into_inner()
            .map_err(|e| failure(e.into_error()))?;
        Ok(SpilledKeyLog {
            file: Arc::new(Mutex::new(file)),
            start_offset: 0,
            last_offset: self.last_offset,
            count: self.count,
            index: Arc::new(self.index.entries),
        })
    }
}
fn write_spilled_pk(w: &mut impl Write, pk: &EncodedPk) -> Result<u64> {
    let len = u32::try_from(pk.0.len()).map_err(failure)?;
    w.write_all(&len.to_le_bytes()).map_err(failure)?;
    w.write_all(&pk.0).map_err(failure)?;
    Ok(4 + u64::from(len))
}
fn read_spilled_pk(r: &mut impl Read) -> Result<EncodedPk> {
    let mut len_buf = [0u8; 4];
    r.read_exact(&mut len_buf).map_err(failure)?;
    let len = u32::from_le_bytes(len_buf) as usize;
    ensure!(
        len <= postberg_index::MAX_PK_LEN,
        EngineError::new("spilled key exceeds index limit")
    );
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf).map_err(failure)?;
    Ok(EncodedPk(buf))
}
fn read_pk_at(file: &mut File, offset: u64) -> Result<EncodedPk> {
    file.seek(SeekFrom::Start(offset)).map_err(failure)?;
    read_spilled_pk(file)
}
#[derive(Clone)]
enum KeySet {
    Memory(Vec<EncodedPk>),
    Spilled(SpilledKeyLog),
}
impl KeySet {
    fn first(&self) -> Result<Option<EncodedPk>> {
        match self {
            Self::Memory(v) => Ok(v.first().cloned()),
            Self::Spilled(log) if log.count == 0 => Ok(None),
            Self::Spilled(log) => {
                let mut f = log.file.lock().unwrap();
                Ok(Some(read_pk_at(&mut f, log.start_offset)?))
            }
        }
    }
    fn last(&self) -> Result<Option<EncodedPk>> {
        match self {
            Self::Memory(v) => Ok(v.last().cloned()),
            Self::Spilled(log) if log.count == 0 => Ok(None),
            Self::Spilled(log) => {
                let mut f = log.file.lock().unwrap();
                Ok(Some(read_pk_at(&mut f, log.last_offset)?))
            }
        }
    }
    fn retained_bytes(&self) -> usize {
        match self {
            Self::Memory(v) => retained_keys(v),
            Self::Spilled(log) => {
                size_of::<SpilledKeyLog>() + log.index.capacity() * size_of::<(usize, u64)>() + 128
            }
        }
    }
    fn position_of(&self, key: &EncodedPk) -> Result<Option<usize>> {
        match self {
            Self::Memory(v) => Ok(v.binary_search(key).ok()),
            Self::Spilled(log) if log.count == 0 => Ok(None),
            Self::Spilled(log) => {
                let mut f = log.file.lock().unwrap();
                let first = read_pk_at(&mut f, log.start_offset)?;
                if key < &first {
                    return Ok(None);
                }
                if key == &first {
                    return Ok(Some(0));
                }
                let last = read_pk_at(&mut f, log.last_offset)?;
                if key > &last {
                    return Ok(None);
                }
                if key == &last {
                    return Ok(Some(log.count - 1));
                }
                let (mut lo_pos, mut lo_off) = (0usize, log.start_offset);
                let mut hi_pos = log.count;
                if !log.index.is_empty() {
                    let (mut a, mut b) = (0usize, log.index.len());
                    while a < b {
                        let mid = a + (b - a) / 2;
                        let (pos, off) = log.index[mid];
                        match read_pk_at(&mut f, off)?.cmp(key) {
                            std::cmp::Ordering::Equal => return Ok(Some(pos)),
                            std::cmp::Ordering::Less => {
                                lo_pos = pos;
                                lo_off = off;
                                a = mid + 1;
                            }
                            std::cmp::Ordering::Greater => {
                                hi_pos = pos;
                                b = mid;
                            }
                        }
                    }
                }
                f.seek(SeekFrom::Start(lo_off)).map_err(failure)?;
                let mut r = BufReader::with_capacity(64 << 10, &mut *f);
                for pos in lo_pos..hi_pos {
                    match read_spilled_pk(&mut r)?.cmp(key) {
                        std::cmp::Ordering::Equal => return Ok(Some(pos)),
                        std::cmp::Ordering::Greater => return Ok(None),
                        std::cmp::Ordering::Less => {}
                    }
                }
                Ok(None)
            }
        }
    }
    fn for_each_chunk(
        &self,
        max_keys: usize,
        max_bytes: usize,
        mut f: impl FnMut(&[EncodedPk]) -> Result<()>,
    ) -> Result<()> {
        match self {
            Self::Memory(v) => {
                if !v.is_empty() {
                    f(v)?;
                }
                Ok(())
            }
            Self::Spilled(log) if log.count == 0 => Ok(()),
            Self::Spilled(log) => {
                let mut offset = log.start_offset;
                let mut remaining = log.count;
                let mut batch = Vec::new();
                while remaining > 0 {
                    batch.clear();
                    let mut batch_bytes = 0usize;
                    {
                        let mut file = log.file.lock().unwrap();
                        file.seek(SeekFrom::Start(offset)).map_err(failure)?;
                        let mut r = BufReader::with_capacity(64 << 10, &mut *file);
                        while remaining > 0 {
                            let pk = read_spilled_pk(&mut r)?;
                            let rec_bytes = 4 + pk.0.len() as u64;
                            let pk_mem = pk.0.len() + size_of::<EncodedPk>();
                            if !batch.is_empty()
                                && (batch.len() >= max_keys
                                    || batch_bytes.saturating_add(pk_mem) > max_bytes)
                            {
                                break;
                            }
                            offset += rec_bytes;
                            remaining -= 1;
                            batch_bytes = batch_bytes.saturating_add(pk_mem);
                            batch.push(pk);
                            if batch.len() >= max_keys || batch_bytes >= max_bytes {
                                break;
                            }
                        }
                    }
                    if !batch.is_empty() {
                        f(&batch)?;
                    }
                }
                Ok(())
            }
        }
    }
    fn for_each(&self, mut f: impl FnMut(EncodedPk) -> Result<()>) -> Result<()> {
        match self {
            Self::Memory(v) => {
                for pk in v {
                    f(pk.clone())?;
                }
                Ok(())
            }
            Self::Spilled(log) if log.count == 0 => Ok(()),
            Self::Spilled(log) => {
                let mut file = log.file.lock().unwrap();
                file.seek(SeekFrom::Start(log.start_offset))
                    .map_err(failure)?;
                let mut r = BufReader::with_capacity(64 << 10, &mut *file);
                for _ in 0..log.count {
                    f(read_spilled_pk(&mut r)?)?;
                }
                Ok(())
            }
        }
    }
}
fn find_chunk<'a>(chunks: &'a [Chunk], key: &EncodedPk) -> Result<Option<&'a Chunk>> {
    let (mut lo, mut hi) = (0usize, chunks.len());
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let last = chunks[mid]
            .keys
            .last()?
            .ok_or_raise(|| EngineError::new("empty staged chunk"))?;
        if &last < key {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Ok(chunks.get(lo))
}
struct Chunk {
    file: DataFile,
    keys: KeySet,
}
// A later transaction can still need TOAST while this batch awaits
// installation. Switch atomically from mutable-format rows to the staged
// files' sorted keys. No row payload or spill scope survives the switch.
enum FrozenRows {
    Pending(Box<MemTable>),
    Staged(Staged),
    // The index now names this successor. Readers can use it immediately,
    // while the sequencer still waits for the rest of the flight.
    Published(Box<Coordinator>),
}
struct Staged {
    credits: Credits,
    chunks: Vec<Chunk>,
    deletes: KeySet,
    index: usize,
    views: Vec<(Arc<State>, Credits)>,
}
enum PendingOps {
    Batch(Vec<IndexOp>),
    Stream {
        deletes: KeySet,
        chunks: Vec<(u32, KeySet)>,
        end_lsn: u64,
    },
}
pub struct Uploaded {
    batch: Arc<FrozenBatch>,
    lease: Option<String>,
}

fn retained_keys(keys: &Vec<EncodedPk>) -> usize {
    keys.capacity() * size_of::<EncodedPk>()
        + keys.iter().map(|k| k.0.capacity() + 32).sum::<usize>()
}
fn commit_bytes(state: &State, batch: &FrozenBatch) -> usize {
    memory_budget().catalog
        + batch.certificate_credits.bytes() * 4
        + batch.commits.len() * 128
        + Coordinator::resident_bytes(state) * 8
}
const INDEX_LIMIT: usize = 256 << 20;
const CHUNK_BYTES: usize = 8 << 20;
const MAX_CHUNKS: usize = 8192;

fn publication_peak(
    index: usize,
    chunks: usize,
    payload: usize,
    largest: usize,
    commit: usize,
) -> usize {
    let staging = 8 * (payload.min(CHUNK_BYTES) + largest);
    (16 << 20) + index + chunks * 8192 + staging.max(commit)
}

#[test]
fn maximum_staging_includes_spill_decode() {
    let peak = publication_peak(
        INDEX_LIMIT,
        MAX_CHUNKS,
        MAX_CHUNKS * CHUNK_BYTES - 1,
        MAX_ROW_BYTES,
        MemoryBudget::new(2 << 30).catalog,
    );
    assert_eq!(peak, 912 << 20);
    let source_and_spill = (1 << 30) + postberg_pg::contract_buffer_bytes(1) + (32 << 20);
    assert!(source_and_spill + peak + (71 << 20) < 2 << 30);
    assert_eq!(index_entry_bytes(4) * 340_000, 272_000_000);
}
pub(crate) fn index_entry_bytes(key_len: usize) -> usize {
    key_len * 8 + 768
}
impl Upload {
    fn peak_bytes(&self, active: &MemTable) -> Result<(usize, usize, bool)> {
        // Size the consolidated key set before acquiring a lease. Include
        // the owned PKs, changes tree, batch copies, masks and intent JSON.
        // Backends without streaming out-of-core apply (e.g. `InMemoryPkIndex`)
        // enforce the 256 MiB working-set limit up front; `LsmPkIndex` +
        // `SpillPool` spill staged key logs to disk within bounded heap RAM.
        let mut index_bytes = 0usize;
        let mut largest = 0;
        let mut payload = 0usize;
        active.sizes(|key_len, size| {
            index_bytes = index_bytes.saturating_add(index_entry_bytes(key_len));
            if self.spill_index.is_none() {
                ensure!(
                    index_bytes <= INDEX_LIMIT,
                    EngineError::new("atomic index working set exceeds 256 MiB")
                );
            }
            largest = largest.max(size);
            payload += size;
            Ok(())
        })?;
        // Row chunk, Arrow builders, dictionary/compression pages, Parquet
        // output and retry body. Bound the number of staged descriptors too.
        let chunks = 1 + payload / CHUNK_BYTES;
        ensure!(
            chunks <= MAX_CHUNKS,
            EngineError::new("too many staged chunks")
        );
        let spilled = self.spill_index.is_some() && index_bytes > INDEX_LIMIT;
        let index_budget = index_bytes.min(INDEX_LIMIT);
        // Check the larger phase. The ordered commit re-enters admission
        // against its actual parent, which may have changed since freeze.
        Ok((
            publication_peak(
                index_budget,
                chunks,
                payload,
                largest,
                self.commit + self.deletes,
            ),
            index_budget,
            spilled,
        ))
    }
    pub fn execute(self, crash: Crash) -> Result<Uploaded> {
        // An independently uploaded batch may wait for a predecessor.
        // Release its runnable lease even for a reversed completion.
        self.execute_with(crash, |_| Ok(()))
            .map(|(upload, _)| upload)
    }
    fn execute_with(
        self,
        crash: Crash,
        before_admission: impl FnOnce(usize) -> Result<()>,
    ) -> Result<(Uploaded, Credits)> {
        let sizing = Credits::sizing();
        let rows_guard = self.batch.rows.read().unwrap();
        let FrozenRows::Pending(active) = &*rows_guard else {
            bail!(EngineError::new("already staged"))
        };
        let (peak, index, spilled) = self.peak_bytes(active)?;
        before_admission(peak)?;
        let mut credits = sizing.admit(peak)?;
        let lease = self
            .checkpoint
            .map(|(cp, b)| {
                cp.staging(
                    &b,
                    self.store.root().into(),
                    None,
                    self.policy,
                    self.exclusive_local,
                )
            })
            .transpose()?;
        ensure!(
            crash != Crash::AfterLease,
            EngineError::new("injected crash after lease")
        );
        let spill_pool = if spilled {
            self.spill_index.as_ref()
        } else {
            None
        };
        let mut chunks = vec![];
        let mut rows = vec![];
        let mut keys = vec![];
        let mut deletes_mem = vec![];
        let mut deletes_spill: Option<SpilledKeyWriter> = None;
        let mut shared_chunk_log: Option<SharedKeyLogFile> = None;
        let mut bytes = 0;

        let mut drain = |rows: &mut Vec<PgTuple>, keys: &mut Vec<EncodedPk>| -> Result<()> {
            if !rows.is_empty() {
                let file = write_data(
                    &*self.store,
                    &self.batch.relation,
                    rows,
                    keys,
                    None,
                    lease.as_deref(),
                    &self.variant_fields,
                )?;
                let chunk_keys = if let Some(pool) = spill_pool {
                    let shared = match &mut shared_chunk_log {
                        Some(s) => s,
                        None => shared_chunk_log.insert(SharedKeyLogFile::new(pool)?),
                    };
                    let ks = KeySet::Spilled(shared.append_slice(keys)?);
                    keys.clear();
                    ks
                } else {
                    KeySet::Memory(std::mem::take(keys))
                };
                chunks.push(Chunk {
                    file,
                    keys: chunk_keys,
                });
                rows.clear();
            }
            Ok(())
        };
        active.consolidated(&credits, |pk, op| {
            match op {
                Mutation::Delete => {
                    if let Some(pool) = spill_pool {
                        let w = match &mut deletes_spill {
                            Some(w) => w,
                            None => deletes_spill.insert(SpilledKeyWriter::new(pool)?),
                        };
                        w.push(&pk)?;
                    } else {
                        deletes_mem.push(pk);
                    }
                }
                Mutation::Insert(row) | Mutation::Update(row) => {
                    bytes += row_bytes(&row);
                    keys.push(pk);
                    rows.push(row);
                    if bytes >= CHUNK_BYTES {
                        drain(&mut rows, &mut keys)?;
                        bytes = 0;
                    }
                }
            }
            Ok(())
        })?;
        drain(&mut rows, &mut keys)?;
        let deletes = match deletes_spill {
            Some(w) => KeySet::Spilled(w.finish()?),
            None => KeySet::Memory(deletes_mem),
        };
        drop(rows);
        drop(rows_guard);
        let retained = 8192
            + deletes.retained_bytes()
            + chunks.capacity() * size_of::<Chunk>()
            + chunks
                .iter()
                .map(|c| c.keys.retained_bytes() + c.file.path.capacity())
                .sum::<usize>();
        let staged = Staged {
            credits: credits.split(retained)?,
            chunks,
            deletes,
            index,
            views: Vec::new(),
        };
        *self.batch.rows.write().unwrap() = FrozenRows::Staged(staged);
        Ok((
            Uploaded {
                batch: self.batch,
                lease,
            },
            credits,
        ))
    }
}
impl Coordinator {
    pub fn binding_id(&self) -> String {
        self.publication
            .checkpoint
            .as_ref()
            .map_or_else(|| format!("{}:1", self.relation.id), |(_, b)| b.key())
    }
    pub fn published_batch_id(&self) -> u64 {
        self.publication.current_published_batch_id
    }
    pub fn checkpoint(&self) -> Option<Arc<Checkpoint>> {
        self.publication
            .checkpoint
            .as_ref()
            .map(|(cp, _)| cp.clone())
    }
    pub fn configure_spill(&mut self, dir: &std::path::Path, threshold: usize) -> Result<()> {
        self.use_spill_pool(crate::SpillPool::new(dir)?, threshold);
        Ok(())
    }
    pub fn use_spill_pool(&mut self, pool: crate::SpillPool, threshold: usize) {
        self.buffer.spool = Some((pool, threshold.max(1)));
    }
    pub fn begin_commit(&mut self, seq: u64, end: u64) {
        self.buffer.begin(seq, end);
    }
    pub fn seal_commit(&mut self) -> Result<()> {
        self.buffer.seal(
            &self.binding_id(),
            (self.state.epoch, self.reset_generation),
        )
    }
    pub fn would_exceed_index(&self, incoming: usize) -> bool {
        self.buffer.index_upper_bound.saturating_add(incoming) > INDEX_LIMIT
    }
    /// Conservative pre-freeze bound, without scanning the spill index on
    /// the sequencer. Repeated mutations only inflate the estimate.
    pub fn publication_bound(&self) -> Result<usize> {
        let w = &self.buffer;
        let index = w.index_upper_bound.min(INDEX_LIMIT);
        let commit = memory_budget().catalog
            + w.certificate_bytes * 8
            + w.commits.len() * 128
            + Self::resident_bytes(&self.state) * 8
            + if self.truncate {
                0
            } else {
                delete_peak(&self.state, index)?
            };
        Ok(publication_peak(
            index,
            (1 + w.payload / CHUNK_BYTES).min(MAX_CHUNKS),
            w.payload,
            w.largest,
            commit,
        ))
    }
    pub fn pressure(&self) -> bool {
        self.truncate
            || self.dirty
            || self.buffer.spilled
            || self.buffer.active.bytes >= 16 << 20
            || self.buffer.certificate_bytes >= 4 << 20
    }
    pub fn cancellations(&self) -> &[checkpoint::CancellationCertificate] {
        &self.buffer.cancellations
    }
    pub fn freeze(&mut self, end_lsn: u64) -> Result<Upload> {
        ensure!(
            !self.failed
                && end_lsn
                    > self
                        .publication
                        .frozen
                        .back()
                        .map_or(self.ack, |b| b.end_lsn),
            EngineError::new("non-monotonic batch or recovery required")
        );
        self.catalog.acquire(self.state.id).map_err(from_exn)?;
        self.seal_commit()?;
        let predecessor = self.publication.predecessor();
        let next = Window {
            spool: self.buffer.spool.clone(),
            ..Default::default()
        };
        let spill_index = self
            .index
            .supports_streaming_apply()
            .then(|| self.buffer.spool.as_ref().map(|(pool, _)| pool.clone()))
            .flatten();
        let deletes = if self.truncate {
            0
        } else {
            let bound = if spill_index.is_some() {
                self.buffer.index_upper_bound.min(INDEX_LIMIT)
            } else {
                self.buffer.index_upper_bound
            };
            delete_peak(&self.state, bound)?
        };
        let window = std::mem::replace(&mut self.buffer, next);
        let batch = Arc::new(FrozenBatch {
            predecessor_batch_id: predecessor,
            successor_batch_id: predecessor
                .checked_add(1)
                .ok_or_raise(|| EngineError::new("batch ID overflow"))?,
            end_lsn,
            schema_generation: self.state.epoch,
            reset_generation: self.reset_generation,
            field_id_map: self.relation.columns.iter().map(|c| c.id).collect(),
            relation: self.relation.clone(),
            rows: std::sync::RwLock::new(FrozenRows::Pending(Box::new(window.active))),
            commits: window.commits,
            cancellations: window.cancellations,
            certificate_credits: window.certificate_credits,
            truncate: std::mem::take(&mut self.truncate),
            schema_change: std::mem::take(&mut self.dirty),
        });
        self.publication.frozen.push_back(batch.clone());
        Ok(Upload {
            policy: self.catalog.retention(),
            exclusive_local: self.catalog.is_exclusive_local(),
            commit: commit_bytes(&self.state, &batch),
            deletes,
            batch,
            store: self.catalog.store(),
            checkpoint: self.publication.checkpoint.clone(),
            spill_index,
            variant_fields: variant_field_ids(&self.state.schema),
        })
    }
    pub fn publish_uploaded(&mut self, uploaded: Uploaded, crash: Crash) -> Result<()> {
        self.commit_uploaded_with_coverage(uploaded, crash, None, None)
    }
    fn commit_uploaded(
        &mut self,
        uploaded: Uploaded,
        crash: Crash,
        admitted: Option<&mut Credits>,
    ) -> Result<()> {
        self.commit_uploaded_with_coverage(uploaded, crash, admitted, None)
    }
    fn commit_uploaded_with_coverage(
        &mut self,
        uploaded: Uploaded,
        crash: Crash,
        mut admitted: Option<&mut Credits>,
        coverage: Option<crate::cutover::PartialCoverage>,
    ) -> Result<()> {
        let Uploaded { batch, lease } = uploaded;
        self.publication.validate(&batch)?;
        self.refresh_external_with(Some(&batch), admitted.as_deref_mut())?;
        ensure!(
            batch.schema_generation == self.state.epoch,
            EngineError::new("stale schema generation")
        );
        validate_reset(
            self.state.reset_generation,
            batch.truncate,
            batch.reset_generation,
        )?;
        let rows = batch.rows.read().unwrap();
        let FrozenRows::Staged(staged) = &*rows else {
            bail!(EngineError::new("missing staged files"))
        };
        let deletes = &staged.deletes;
        let delete_bytes = if batch.truncate {
            0
        } else {
            delete_peak(&self.state, staged.index)?
        };
        let commit = publication_peak(
            staged.index,
            staged.chunks.len(),
            0,
            0,
            commit_bytes(&self.state, &batch) + delete_bytes,
        );
        let needed = commit
            .checked_sub(staged.credits.bytes())
            .ok_or_raise(|| EngineError::new("retained metadata exceeds commit budget"))?;
        let mut fresh;
        let credits = if let Some(credits) = admitted {
            // A trusted replacement can enlarge the parent after staging.
            // Retain Staged's separate credits and lease, but release the
            // runnable worker before waiting for a larger reservation.
            if credits.bytes() < needed {
                drop(std::mem::take(credits));
                *credits = Credits::worker(needed)?;
            } else {
                drop(credits.split(credits.bytes() - needed)?);
            }
            credits
        } else {
            fresh = Credits::worker(needed)?;
            &mut fresh
        };
        let delete_credits = credits.split(delete_bytes)?;
        let mut next = self.state.successor();
        next.lsn = batch.end_lsn;
        next.staging_id = lease.clone();
        next.reset_generation = batch.reset_generation;
        if batch.truncate {
            next.files.clear();
            next.stats.clear();
            next.additional_positions.clear();
        }
        let mut changes = BTreeMap::<u32, Roaring64Bitmap>::new();
        let mut mask = |keys: &[EncodedPk]| -> Result<()> {
            if !batch.truncate {
                for (pk, loc) in keys.iter().zip(
                    self.index
                        .get_batch(self.relation.id, keys)
                        .map_err(from_exn)?,
                ) {
                    let Some(loc) = loc else { continue };
                    if let Some(active) = &mut self.active
                        && active.files.contains(&loc.file_id)
                    {
                        if active.witness.len() >= self.limits.memory / 512 {
                            // A long-running job must not pin unbounded CDC history.
                            self.active = None;
                        } else {
                            active.witness.insert(checkpoint::digest(&pk.0), None);
                        }
                    }
                    changes
                        .entry(loc.file_id)
                        .or_default()
                        .insert(loc.row_pos as u64);
                }
            }
            Ok(())
        };
        deletes.for_each_chunk(KEY_CHUNK_MAX_KEYS, KEY_CHUNK_MAX_BYTES, &mut mask)?;
        let deletes_keys = deletes.clone();
        let mut chunk_keys = Vec::with_capacity(staged.chunks.len());
        for chunk in &staged.chunks {
            chunk
                .keys
                .for_each_chunk(KEY_CHUNK_MAX_KEYS, KEY_CHUNK_MAX_BYTES, &mut mask)?;
            let id = attach(&mut next, chunk.file.clone(), batch.end_lsn)?;
            next.stats.insert(
                id,
                postberg_iceberg::FileStats {
                    min_pk: chunk
                        .keys
                        .first()?
                        .ok_or_raise(|| EngineError::new("empty data file"))?
                        .0,
                    max_pk: chunk
                        .keys
                        .last()?
                        .ok_or_raise(|| EngineError::new("empty data file"))?
                        .0,
                    ..Default::default()
                },
            );
            chunk_keys.push((id, chunk.keys.clone()));
        }
        drop(rows);
        if let Some(active) = &mut self.active
            && !active.witness.is_empty()
        {
            deletes_keys.for_each(|pk| {
                if let Some(expected) = active.witness.get_mut(&checkpoint::digest(&pk.0)) {
                    *expected = None;
                }
                Ok(())
            })?;
            for (id, keys) in &chunk_keys {
                let mut pos = 0usize;
                keys.for_each(|pk| {
                    let row_pos = pos.try_into().map_err(failure)?;
                    pos += 1;
                    if let Some(expected) = active.witness.get_mut(&checkpoint::digest(&pk.0)) {
                        *expected = Some(RowLocation {
                            file_id: *id,
                            row_pos,
                            commit_lsn: batch.end_lsn,
                        });
                    }
                    Ok(())
                })?;
            }
        }
        let pending_ops = PendingOps::Stream {
            deletes: deletes_keys,
            chunks: chunk_keys,
            end_lsn: batch.end_lsn,
        };
        let masks = if self.active.is_some() {
            changes.clone()
        } else {
            std::mem::take(&mut changes)
        };
        let proposal = lease.map(|lease| Proposal {
            key: self.binding_id(),
            lease,
            parent: self.state.id,
            predecessor: batch.predecessor_batch_id,
            successor: batch.successor_batch_id,
            commits: batch.commits.clone(),
            cancellations: batch.cancellations.clone(),
        });
        self.publish_for(
            next,
            pending_ops,
            masks,
            PublicationKind::Overwrite {
                reset: batch.truncate,
                deletes: delete_credits,
            },
            crash,
            proposal,
            Some(&batch),
            coverage,
        )?;
        if batch.truncate || batch.schema_change {
            self.active = None;
        }
        if let Some(active) = &mut self.active {
            active.installation_cursor = cursor(&self.state);
            for (id, dv) in changes {
                if active.files.contains(&id) {
                    *active.delta.entry(id).or_default() |= dv;
                }
            }
        }
        self.publication.current_published_batch_id = batch.successor_batch_id;
        self.publication.frozen.pop_front();
        Ok(())
    }
    pub fn flush(&mut self, lsn: u64, crash: Crash) -> Result<()> {
        ensure!(
            !self.failed && self.publication.frozen.is_empty(),
            EngineError::new("recovery or prior publication required")
        );
        if lsn <= self.ack {
            self.buffer.clear();
            self.truncate = false;
            self.reset_generation = self.state.reset_generation;
            if self.dirty {
                self.recover()?;
            }
            return Ok(());
        }
        let upload = self.freeze(lsn)?;
        self.publish_uploaded(upload.execute(crash)?, crash)
    }

    /// Atomically publish buffered backfill mutations and their matching
    /// [`crate::cutover::PartialCoverage`] cursor in one replayable `PREPARED`
    /// checkpoint intent and catalog commit.
    pub fn flush_with_coverage(
        &mut self,
        lsn: u64,
        coverage: crate::cutover::PartialCoverage,
        crash: Crash,
    ) -> Result<()> {
        ensure!(
            !self.failed && self.publication.frozen.is_empty(),
            EngineError::new("recovery or prior publication required")
        );
        ensure!(
            coverage.committed_cut_lsn == lsn,
            EngineError::new("coverage cut LSN must match publication LSN")
        );
        let upload = self.freeze(lsn)?;
        self.commit_uploaded_with_coverage(upload.execute(crash)?, crash, None, Some(coverage))
    }

    /// Begin streaming initial table bootstrap, taking ownership of `self` and
    /// returning it from [`OwnedBootstrapWriter::finish`].
    pub fn into_bootstrap(mut self, lsn: u64) -> Result<OwnedBootstrapWriter> {
        let state = self.init_bootstrap_state(lsn)?;
        Ok(OwnedBootstrapWriter {
            coord: Some(Box::new(self)),
            state,
        })
    }

    /// Begin streaming initial table bootstrap for an empty destination (`state.id == 0`).
    ///
    /// Rows are sorted, encoded to Parquet, uploaded to object storage, and spilled into
    /// bounded external sorted runs in chunks well below the 128 MiB / 256 MiB limits,
    /// then committed atomically as one Iceberg snapshot in [`BootstrapWriter::finish`].
    pub fn begin_bootstrap(&mut self, lsn: u64) -> Result<BootstrapWriter<'_>> {
        let state = self.init_bootstrap_state(lsn)?;
        Ok(BootstrapWriter { coord: self, state })
    }

    fn init_bootstrap_state(&mut self, lsn: u64) -> Result<BootstrapState> {
        ensure!(
            !self.failed && self.publication.frozen.is_empty() && self.state.id == 0,
            EngineError::new("streaming bootstrap requires an empty, healthy destination")
        );
        self.catalog.acquire(self.state.id).map_err(from_exn)?;
        let lease = self
            .publication
            .checkpoint
            .as_ref()
            .map(|(cp, b)| {
                cp.staging(
                    b,
                    self.catalog.store().root().into(),
                    None,
                    self.catalog.retention(),
                    self.catalog.is_exclusive_local(),
                )
            })
            .transpose()?;
        let dir = if let Some((pool, _)) = &self.buffer.spool {
            crate::LockedTempDir::new_in(&pool.dir)?
        } else {
            crate::LockedTempDir::new()?
        };
        let pk_runs = crate::runs::Runs::new(dir.path(), 32 << 20);
        let mut next = self.state.successor();
        next.lsn = lsn;
        next.staging_id = lease.clone();
        Ok(BootstrapState {
            lsn,
            lease,
            next,
            _dir: dir,
            pk_runs: Some(pk_runs),
            chunk_rows: Vec::new(),
            chunk_bytes: 0,
            chunk_bytes_limit: CHUNK_BYTES,
            chunk_rows_limit: 32_768,
            total_rows: 0,
            descriptor_credits: Credits::default(),
        })
    }
    pub(crate) fn publish(
        &mut self,
        next: State,
        ops: Vec<IndexOp>,
        masks: BTreeMap<u32, Roaring64Bitmap>,
        kind: PublicationKind,
        crash: Crash,
        proposal: Option<Proposal>,
    ) -> Result<()> {
        self.publish_for(
            next,
            PendingOps::Batch(ops),
            masks,
            kind,
            crash,
            proposal,
            None,
            None,
        )
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "internal publish path takes explicit operation batch, crash point, and override hooks"
    )]
    fn publish_for(
        &mut self,
        mut next: State,
        ops: PendingOps,
        masks: BTreeMap<u32, Roaring64Bitmap>,
        kind: PublicationKind,
        crash: Crash,
        proposal: Option<Proposal>,
        batch: Option<&FrozenBatch>,
        coverage: Option<crate::cutover::PartialCoverage>,
    ) -> Result<()> {
        self.failed = true;
        let mut moves = None;
        let (op, reset, deletes, _worker) = match kind {
            PublicationKind::Replace(journal) => {
                moves = journal;
                let scratch = if masks.is_empty() {
                    0
                } else {
                    delete_peak(&next, INDEX_LIMIT)?
                };
                let mut worker = Credits::worker(memory_budget().catalog + scratch)?;
                ("replace", false, worker.split(scratch)?, Some(worker))
            }
            PublicationKind::Overwrite { reset, deletes } => ("overwrite", reset, deletes, None),
        };
        let mut meta = if masks.is_empty() {
            self.catalog.metadata().map_err(from_exn)?
        } else {
            std::thread::scope(|scope| -> Result<serde_json::Value> {
                let metadata = scope.spawn(|| self.catalog.metadata().map_err(from_exn));
                write_deletes(&*self.catalog.store(), &mut next, masks, &deletes)?;
                metadata
                    .join()
                    .map_err(|_| exn::Exn::new(EngineError::new("catalog reader failed")))?
            })?
        };
        drop(deletes);
        next.allocate(&meta).map_err(from_exn)?;
        next.catalog_retention = matches!(
            self.catalog.retention(),
            Some(postberg_iceberg::Retention::Catalog { .. })
        );
        next.expire_policy = self.catalog.retention().and_then(|r| r.retention_policy());
        if let Some((cp, binding)) = &self.publication.checkpoint {
            next.pinned = cp.pins(binding);
        }
        // Include removed data descriptors and obsolete delete descriptors.
        // The writer deduplicates surviving paths and shared v2 delete files.
        next.removed = self
            .state
            .files
            .iter()
            .filter(|(id, f)| {
                next.files.get(id).is_none_or(|n| {
                    n.delete.as_ref().map(|d| (&d.path, d.offset))
                        != f.delete.as_ref().map(|d| (&d.path, d.offset))
                })
            })
            .map(|(_, f)| f.clone())
            .collect();
        for (path, extra) in &self.state.additional_positions {
            let f = self
                .state
                .files
                .values()
                .find(|f| f.path == *path)
                .ok_or_raise(|| EngineError::new("lost legacy target"))?;
            for d in extra {
                if next
                    .additional_positions
                    .get(path)
                    .is_some_and(|kept| kept.iter().any(|other| other.path == d.path))
                {
                    continue;
                }
                let mut copy = f.clone();
                copy.delete = Some(d.clone());
                next.removed.push(copy);
            }
        }
        let successor_credits = Self::reserve_state(&next, &self.relation)?;
        let prepared = if let Some((cp, binding)) = &self.publication.checkpoint {
            ensure!(
                meta["table-uuid"] == binding.table_uuid,
                EngineError::new("catalog UUID changed")
            );
            let mut proposal =
                proposal.ok_or_raise(|| EngineError::new("missing staging lease"))?;
            let mut retries = 0;
            loop {
                let p = cp.prepare_with_coverage_fn(
                    proposal.clone(),
                    &next,
                    || {
                        postberg_iceberg::commit_request(
                            &*self.catalog.store(),
                            &meta,
                            self.state.id,
                            &next,
                            op,
                        )
                        .map_err(from_exn)
                    },
                    coverage.clone(),
                )?;
                ensure!(
                    crash != Crash::BeforeCatalog,
                    EngineError::new("injected crash after PREPARED")
                );
                let outcome = cp.post(&p, &*self.catalog)?;
                if outcome == Outcome::Rejected && retries < 8 {
                    meta = self.catalog.metadata().map_err(from_exn)?;
                    if p.allocation_lost(&meta) {
                        proposal.lease = cp.retry_allocation(&p, &meta)?;
                        next.staging_id = Some(proposal.lease.clone());
                        next.allocate(&meta).map_err(from_exn)?;
                        next.pinned = cp.pins(binding);
                        retries += 1;
                        continue;
                    }
                }
                if outcome != Outcome::Committed {
                    cp.finish(&p, outcome)?;
                    bail!(EngineError::new("catalog rejected proposal"));
                }
                break Some((cp, p));
            }
        } else {
            ensure!(
                crash != Crash::BeforeCatalog,
                EngineError::new("injected crash before catalog")
            );
            self.catalog
                .commit(self.state.id, &next, op)
                .map_err(from_exn)?;
            None
        };
        bind_dictionary(
            &mut next,
            &meta,
            prepared
                .as_ref()
                .map_or(0, |(_, p)| p.successor.dict_generation),
        )?;
        ensure!(
            crash != Crash::AfterCatalog,
            EngineError::new("injected crash after catalog")
        );
        if let Some(batch) = batch {
            let mut view = next.clone();
            view.masks.clear();
            let credits = Self::reserve_state(&view, &self.relation)?;
            batch.publish_view(Arc::new(view), credits);
        }
        if let Some(journal) = moves {
            let table = self.relation.id;
            self.index
                .rebuild_if(table, cursor(&self.state), cursor(&next), &mut |emit| {
                    journal
                        .stream(&*self.index, table, &mut |pk, loc| {
                            emit(pk, loc).map_err(from_exn)
                        })
                        .map_err(to_index)
                })
                .map_err(from_exn)?;
        } else {
            match ops {
                PendingOps::Batch(ops) => {
                    self.index
                        .apply_batch(self.relation.id, &ops, cursor(&next), reset)
                        .map_err(from_exn)?;
                }
                PendingOps::Stream {
                    deletes,
                    chunks,
                    end_lsn,
                } => {
                    self.index
                        .apply_stream(self.relation.id, cursor(&next), reset, &mut |emit| {
                            deletes
                                .for_each(|pk| emit(IndexOp::Delete(pk)).map_err(from_exn))
                                .map_err(to_index)?;
                            for (file_id, keys) in &chunks {
                                let mut pos = 0usize;
                                keys.for_each(|pk| {
                                    let row_pos = pos.try_into().map_err(failure)?;
                                    pos += 1;
                                    emit(IndexOp::Put(
                                        pk,
                                        RowLocation {
                                            file_id: *file_id,
                                            row_pos,
                                            commit_lsn: end_lsn,
                                        },
                                    ))
                                    .map_err(from_exn)
                                })
                                .map_err(to_index)?;
                            }
                            Ok(())
                        })
                        .map_err(from_exn)?;
                }
            }
        }
        ensure!(
            crash != Crash::AfterIndex,
            EngineError::new("injected crash after index")
        );
        if let Some((cp, p)) = prepared {
            cp.finish(&p, Outcome::Committed)?;
            self.publication.current_published_batch_id = p.successor_batch_id;
        }
        self.ack = self.ack.max(next.lsn);
        next.removed = Vec::new();
        next.pinned.clear();
        next.inherited.clear();
        self.state = next;
        self.resident = successor_credits;
        self.failed = false;
        Ok(())
    }
}

struct BootstrapState {
    lsn: u64,
    lease: Option<String>,
    next: State,
    _dir: crate::LockedTempDir,
    pk_runs: Option<crate::runs::Runs>,
    chunk_rows: Vec<(EncodedPk, PgTuple)>,
    chunk_bytes: usize,
    chunk_bytes_limit: usize,
    chunk_rows_limit: usize,
    total_rows: u64,
    descriptor_credits: Credits,
}

impl BootstrapState {
    fn set_spool_quota(&mut self, quota: crate::admission::SpoolQuota) {
        if let Some(runs) = self.pk_runs.take() {
            self.pk_runs = Some(runs.with_quota(quota));
        }
    }

    fn push_row(&mut self, coord: &Coordinator, row: PgTuple) -> Result<()> {
        let pk = key(&coord.relation, &row)?;
        ensure!(
            pk.0.len() <= postberg_index::MAX_PK_LEN,
            EngineError::new("key exceeds index limit")
        );
        let rb = row_bytes(&row)
            .saturating_add(pk.0.len())
            .saturating_add(64);
        ensure!(
            rb <= crate::buffer::MAX_ROW_BYTES,
            EngineError::new("row exceeds maximum decoded row size")
        );
        if !self.chunk_rows.is_empty()
            && (self.chunk_bytes.saturating_add(rb) > self.chunk_bytes_limit
                || self.chunk_rows.len() >= self.chunk_rows_limit)
        {
            self.flush_chunk(coord)?;
        }
        self.chunk_rows.push((pk, row));
        self.chunk_bytes = self.chunk_bytes.saturating_add(rb);
        if self.chunk_bytes >= self.chunk_bytes_limit
            || self.chunk_rows.len() >= self.chunk_rows_limit
        {
            self.flush_chunk(coord)?;
        }
        Ok(())
    }

    fn flush_chunk(&mut self, coord: &Coordinator) -> Result<()> {
        if self.chunk_rows.is_empty() {
            return Ok(());
        }
        let batch_bytes = self.chunk_bytes;
        // Reserve worst-case Arrow + Parquet + upload buffer working set before encoding.
        let _stage = Credits::reserve(batch_bytes.saturating_mul(2).max(1 << 20))?;
        let mut batch = std::mem::take(&mut self.chunk_rows);
        self.chunk_bytes = 0;
        batch.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for pair in batch.windows(2) {
            ensure!(
                pair[0].0 != pair[1].0,
                EngineError::new("duplicate primary key in initial bootstrap")
            );
        }
        let mut keys = Vec::with_capacity(batch.len());
        let mut rows = Vec::with_capacity(batch.len());
        for (pk, row) in batch {
            keys.push(pk);
            rows.push(row);
        }
        let store = coord.catalog.store();
        let variant_fields = variant_field_ids(&self.next.schema);
        let mut file = write_data(
            &*store,
            &coord.relation,
            &rows,
            &keys,
            None,
            self.lease.as_deref(),
            &variant_fields,
        )?;
        drop(rows);
        self.next.next_file = self
            .next
            .next_file
            .checked_add(1)
            .ok_or_raise(|| EngineError::new("file ID overflow"))?;
        let file_id = self.next.next_file;
        file.snapshot = self.next.id;
        file.lsn = self.lsn;
        self.next.stats.insert(
            file_id,
            postberg_iceberg::FileStats {
                tier: postberg_iceberg::Tier::L0,
                min_pk: keys[0].0.clone(),
                max_pk: keys.last().unwrap().0.clone(),
                ..Default::default()
            },
        );
        self.next.files.insert(file_id, file);
        // Charge incremental descriptor and key-range memory as each slice attaches
        // and enforce snapshot descriptor capacity before uploading further chunks.
        postberg_iceberg::validate_capacity(&self.next).map_err(from_exn)?;
        self.descriptor_credits = Credits::default();
        self.descriptor_credits = Coordinator::reserve_state(&self.next, &coord.relation)?;

        let runs = self
            .pk_runs
            .as_mut()
            .ok_or_raise(|| EngineError::new("bootstrap already finished"))?;
        for (row_pos, pk) in keys.into_iter().enumerate() {
            let loc = RowLocation {
                file_id,
                row_pos: u32::try_from(row_pos).map_err(failure)?,
                commit_lsn: self.lsn,
            };
            runs.push(pk.0, loc.encode().to_vec())?;
            self.total_rows += 1;
        }
        Ok(())
    }

    fn finish(&mut self, coord: &mut Coordinator, crash: Crash) -> Result<u64> {
        self.flush_chunk(coord)?;
        ensure!(
            crash != Crash::AfterLease,
            EngineError::new("injected crash after lease")
        );
        let lease = self.lease.take();
        let pk_runs = self
            .pk_runs
            .take()
            .ok_or_raise(|| EngineError::new("bootstrap already finished"))?;
        // Externally merge and validate global PK uniqueness across all chunks
        // BEFORE making any Iceberg snapshot visible in the catalog.
        let verified_run = pk_runs.merge_to_verified_file()?;
        let mut next = std::mem::take(&mut self.next);
        let lsn = self.lsn;
        let total_rows = self.total_rows;
        // Transfer descriptor credits into `successor_credits` below without double-charging.
        self.descriptor_credits = Credits::default();

        coord.failed = true;
        let _worker = Credits::worker(memory_budget().catalog)?;
        let mut meta = coord.catalog.metadata().map_err(from_exn)?;
        next.allocate(&meta).map_err(from_exn)?;
        next.catalog_retention = matches!(
            coord.catalog.retention(),
            Some(postberg_iceberg::Retention::Catalog { .. })
        );
        next.expire_policy = coord.catalog.retention().and_then(|r| r.retention_policy());
        if let Some((cp, binding)) = &coord.publication.checkpoint {
            next.pinned = cp.pins(binding);
        }
        let successor_credits = Coordinator::reserve_state(&next, &coord.relation)?;
        let prepared = if let Some((cp, binding)) = &coord.publication.checkpoint {
            ensure!(
                meta["table-uuid"] == binding.table_uuid,
                EngineError::new("catalog UUID changed")
            );
            let predecessor = coord.publication.predecessor();
            let successor = predecessor
                .checked_add(1)
                .ok_or_raise(|| EngineError::new("batch ID overflow"))?;
            let mut proposal = Proposal {
                key: binding.key(),
                lease: lease.ok_or_raise(|| EngineError::new("missing staging lease"))?,
                parent: coord.state.id,
                predecessor,
                successor,
                commits: vec![],
                cancellations: vec![],
            };
            let mut retries = 0;
            loop {
                let p = cp.prepare_with(proposal.clone(), &next, || {
                    postberg_iceberg::commit_request(
                        &*coord.catalog.store(),
                        &meta,
                        coord.state.id,
                        &next,
                        "overwrite",
                    )
                    .map_err(from_exn)
                })?;
                ensure!(
                    crash != Crash::BeforeCatalog,
                    EngineError::new("injected crash after PREPARED")
                );
                let outcome = cp.post(&p, &*coord.catalog)?;
                if outcome == Outcome::Rejected && retries < 8 {
                    meta = coord.catalog.metadata().map_err(from_exn)?;
                    if p.allocation_lost(&meta) {
                        proposal.lease = cp.retry_allocation(&p, &meta)?;
                        next.staging_id = Some(proposal.lease.clone());
                        next.allocate(&meta).map_err(from_exn)?;
                        next.pinned = cp.pins(binding);
                        retries += 1;
                        continue;
                    }
                }
                if outcome != Outcome::Committed {
                    cp.finish(&p, outcome)?;
                    bail!(EngineError::new("catalog rejected proposal"));
                }
                break Some((cp, p));
            }
        } else {
            ensure!(
                crash != Crash::BeforeCatalog,
                EngineError::new("injected crash before catalog")
            );
            coord
                .catalog
                .commit(coord.state.id, &next, "overwrite")
                .map_err(from_exn)?;
            None
        };
        bind_dictionary(
            &mut next,
            &meta,
            prepared
                .as_ref()
                .map_or(0, |(_, p)| p.successor.dict_generation),
        )?;
        ensure!(
            crash != Crash::AfterCatalog,
            EngineError::new("injected crash after catalog")
        );
        let table = coord.relation.id;
        coord
            .index
            .rebuild(table, cursor(&next), &mut |emit| {
                verified_run
                    .stream(|(k, v)| {
                        let loc = RowLocation::decode(&v).map_err(from_exn)?;
                        emit(EncodedPk(k), loc).map_err(from_exn)
                    })
                    .map_err(to_index)
            })
            .map_err(from_exn)?;
        drop(verified_run);
        ensure!(
            crash != Crash::AfterIndex,
            EngineError::new("injected crash after index")
        );
        if let Some((cp, p)) = prepared {
            cp.finish(&p, Outcome::Committed)?;
            coord.publication.current_published_batch_id = p.successor_batch_id;
        }
        coord.ack = coord.ack.max(lsn);
        next.removed = Vec::new();
        next.pinned.clear();
        next.inherited.clear();
        coord.state = next;
        coord.resident = successor_credits;
        coord.failed = false;
        Ok(total_rows)
    }

    fn abandon_if_active(&mut self, coord: &Coordinator) {
        if let Some(lease) = self.lease.take()
            && let Some((cp, _)) = &coord.publication.checkpoint
        {
            let _ = cp.abandon(lease);
        }
    }
}

/// Borrowed chunked streaming writer for initial table bootstrap.
pub struct BootstrapWriter<'a> {
    coord: &'a mut Coordinator,
    state: BootstrapState,
}

impl BootstrapWriter<'_> {
    /// Override per-chunk memory and row flush thresholds.
    pub fn with_chunk_limits(mut self, max_bytes: usize, max_rows: usize) -> Self {
        self.state.chunk_bytes_limit = max_bytes.max(1);
        self.state.chunk_rows_limit = max_rows.max(1);
        self
    }

    /// Enforce disk, descriptor, and free-space limits on bootstrap sorted runs.
    pub fn with_spool_quota(mut self, quota: crate::admission::SpoolQuota) -> Self {
        self.state.set_spool_quota(quota);
        self
    }

    pub fn push_row(&mut self, row: PgTuple) -> Result<()> {
        self.state.push_row(self.coord, row)
    }

    pub fn push_chunk(&mut self, rows: impl IntoIterator<Item = PgTuple>) -> Result<()> {
        for row in rows {
            self.push_row(row)?;
        }
        Ok(())
    }

    pub fn flush_chunk(&mut self) -> Result<()> {
        self.state.flush_chunk(self.coord)
    }

    pub fn finish(mut self, crash: Crash) -> Result<u64> {
        self.state.finish(self.coord, crash)
    }
}

impl Drop for BootstrapWriter<'_> {
    fn drop(&mut self) {
        self.state.abandon_if_active(self.coord);
    }
}

/// Owned chunked streaming writer for initial table bootstrap that returns its
/// [`Coordinator`] once committed.
pub struct OwnedBootstrapWriter {
    coord: Option<Box<Coordinator>>,
    state: BootstrapState,
}

impl OwnedBootstrapWriter {
    pub fn with_chunk_limits(mut self, max_bytes: usize, max_rows: usize) -> Self {
        self.state.chunk_bytes_limit = max_bytes.max(1);
        self.state.chunk_rows_limit = max_rows.max(1);
        self
    }

    /// Enforce disk, descriptor, and free-space limits on bootstrap sorted runs.
    pub fn with_spool_quota(mut self, quota: crate::admission::SpoolQuota) -> Self {
        self.state.set_spool_quota(quota);
        self
    }

    pub fn push_chunk(&mut self, rows: impl IntoIterator<Item = PgTuple>) -> Result<()> {
        let coord = self
            .coord
            .as_ref()
            .ok_or_raise(|| EngineError::new("bootstrap already finished"))?;
        for row in rows {
            self.state.push_row(coord, row)?;
        }
        Ok(())
    }

    pub fn finish(mut self, crash: Crash) -> Result<(Coordinator, u64)> {
        let mut coord = self
            .coord
            .take()
            .ok_or_raise(|| EngineError::new("bootstrap already finished"))?;
        let rows = self.state.finish(&mut coord, crash)?;
        Ok((*coord, rows))
    }
}

impl Drop for OwnedBootstrapWriter {
    fn drop(&mut self) {
        if let Some(coord) = &self.coord {
            self.state.abandon_if_active(coord);
        }
    }
}
impl Coordinator {
    /// Bind only during startup, after the managed writer handoff. Resolve
    /// outstanding requests before allowing a fresh staging lease.
    pub fn bind(&mut self, cp: Arc<Checkpoint>, binding: Binding) -> Result<()> {
        ensure!(
            binding.source_relation_incarnation.table_oid == self.relation.id,
            EngineError::new("source OID changed")
        );
        cp.register(binding.clone())?;
        self.publication.checkpoint = Some((cp, binding));
        self.recover_bound()
    }
    pub(crate) fn recover_bound(&mut self) -> Result<()> {
        self.active = None;
        self.failed = true;
        let (cp, binding) = self
            .publication
            .checkpoint
            .as_ref()
            .ok_or_raise(|| EngineError::new("missing checkpoint"))?;
        let _metadata = Credits::catalog()?;
        let mut meta = self.catalog.metadata().map_err(from_exn)?;
        ensure!(
            meta["table-uuid"] == binding.table_uuid,
            EngineError::new("destination UUID changed")
        );
        let mut t = cp
            .table(&binding.key())
            .ok_or_raise(|| EngineError::new("unregistered table"))?;
        self.catalog.acquire(t.last_snapshot_id).map_err(from_exn)?;
        let mut pending = cp.pending(binding)?;
        // After a crash, a consumed allocation with unchanged main fences
        // all old copies. Replay WAL from the unchanged checkpoint.
        if let Some(p) = &pending
            && p.allocation_lost(&meta)
        {
            cp.finish(p, Outcome::Rejected)?;
            pending = None;
        }
        if let Some(p) = &pending {
            let mut outcome = p.classify(&meta);
            if postberg_iceberg::head(&meta)
                .map_err(from_exn)?
                .map(|n| n as i64)
                == p.expected_parent_snapshot_id
            {
                let _replay = cp.post(p, &*self.catalog)?;
                meta = self.catalog.metadata().map_err(from_exn)?;
                outcome = p.classify(&meta);
            }
            if outcome != Outcome::Committed {
                let rejected = outcome == Outcome::Rejected;
                cp.finish(p, outcome)?;
                if cp.trusted() && rejected {
                    pending = None;
                } else {
                    bail!(EngineError::new(
                        "rejected intent, verify catalog head before restart"
                    ));
                }
            }
            if let Some(p) = &pending {
                p.verify_committed(&*self.catalog)?;
                t = p.successor.clone();
            }
        }
        postberg_iceberg::validate_descriptor(&meta).map_err(from_exn)?;
        let external = postberg_iceberg::head(&meta).map_err(from_exn)?
            != (t.last_snapshot_id != 0).then_some(t.last_snapshot_id);
        ensure!(
            !external || (cp.trusted() && t.last_snapshot_id != 0),
            EngineError::new("unexplained catalog head")
        );
        // Raw manifests, path maps, decoded masks, and the current
        // Parquet input and Arrow batches must fit before reconstruction.
        // Startup is sequential. Bound parallel cold rebuilds by sharing
        // a single scratch slot even across independent coordinators.
        static REBUILD: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _slot = REBUILD.lock().unwrap();
        let _recovery = Credits::reserve(if t.last_snapshot_id == 0 {
            0
        } else {
            memory_budget().recovery
        })?;
        let spool_dir = self
            .buffer
            .spool
            .as_ref()
            .map(|(pool, _)| pool.dir.as_path());
        if external {
            if let Some(p) = &pending {
                // Resolve the exact durable successor before admitting an
                // external interval following its catalog acceptance.
                let anchor = cp.load_anchor(&*self.catalog.store(), &meta, &t)?;
                rebuild(
                    &*self.index,
                    &*self.catalog.store(),
                    &anchor,
                    &self.relation,
                    spool_dir,
                )?;
                cp.finish(p, Outcome::Committed)?;
                t = cp
                    .table(&binding.key())
                    .ok_or_raise(|| EngineError::new("lost successor"))?;
            }
            t = self
                .reconcile(&meta, cp, &t)
                .or_raise(|| EngineError::new("destination quarantined, reconciliation failed"))?;
        }
        if t.last_snapshot_id != 0 {
            let mut state = cp.load_anchor(&*self.catalog.store(), &meta, &t)?;
            ensure!(
                state.slot == self.state.slot && state.version == self.state.version,
                EngineError::new("slot or format mismatch")
            );
            self.relation = serde_json::from_value(state.relation.clone()).map_err(failure)?;
            let c = cursor(&state);
            if self.index.cursor(self.relation.id).map_err(from_exn)? != c {
                rebuild(
                    &*self.index,
                    &*self.catalog.store(),
                    &state,
                    &self.relation,
                    spool_dir,
                )?;
            }
            // Raw recovery needs every delete mask for the scan. Release
            // them with the scratch reservation, just as a hot successor
            // does. Point reads own only temporary masks.
            state.masks.clear();
            self.resident = Self::reserve_state(&state, &self.relation)?;
            self.state = state;
        } else {
            ensure!(
                self.state.id == 0
                    && t.last_published_batch_id == 0
                    && t.last_data_lsn == 0
                    && t.dictionary.is_none()
                    && t.covered_through_lsn == 0,
                EngineError::new("lost catalog head")
            );
            self.index
                .apply_batch(self.relation.id, &[], Default::default(), true)
                .map_err(from_exn)?;
        }
        if !external && let Some(p) = &pending {
            cp.finish(p, Outcome::Committed)?;
        }
        self.publication.current_published_batch_id = t.last_published_batch_id;
        self.publication.frozen.clear();
        self.buffer.clear();
        self.truncate = false;
        self.dirty = false;
        self.active = None;
        self.reset_generation = t.reset_generation;
        self.ack = t.covered_through_lsn;
        self.failed = false;
        Ok(())
    }
    pub fn cancelled_only(&self) -> Result<bool> {
        if self.state.id == 0 || self.dirty || self.truncate || self.buffer.cancellations.is_empty()
        {
            return Ok(false);
        }
        let mut empty = true;
        self.buffer.active.sizes(|_, _| {
            empty = false;
            Ok(())
        })?;
        Ok(empty)
    }
    // A smaller replay window can cancel all work on this table while a
    // different table pins feedback. If a subsequent data batch advances
    // this table's replay floor, its intent must also carry those proofs.
    pub fn carry_cancellations(
        &mut self,
        mut proof: checkpoint::CancellationCertificate,
    ) -> Result<()> {
        ensure!(
            proof.table_binding_id == self.binding_id()
                && proof.min_lsn > self.ack
                && (proof.generation == (self.state.epoch, self.state.reset_generation)
                    || (proof.generation.0 < self.state.epoch
                        && proof.generation.1 == self.state.reset_generation)),
            EngineError::new("deferred proof does not match the published generation")
        );
        // Preserve a separate predecessor proof across a reset.
        if let Some(current) = self.buffer.cancellations.first()
            && current.generation == proof.generation
        {
            proof.extend(current)?;
            self.buffer.cancellations.clear();
            self.buffer.certificate_bytes = 0;
            self.buffer.certificate_credits = Credits::default();
        }
        let bytes = proof.charge();
        self.buffer.certificate_credits.grow(bytes * 2)?;
        self.buffer.certificate_bytes += bytes;
        ensure!(
            self.buffer.certificate_bytes <= 32 << 20,
            EngineError::new("cancellation capacity exceeded")
        );
        self.buffer.cancellations.push(proof);
        Ok(())
    }
    pub fn retire_cancellations(&mut self) {
        self.buffer.clear();
    }
}
pub struct PublicationJob {
    worker: Coordinator,
    upload: Upload,
}
pub struct Installed {
    batch: Arc<FrozenBatch>,
}
impl PublicationJob {
    pub fn run(self) -> Result<Installed> {
        self.run_with_admission(|_| Ok(()))
    }
    /// Observe the exact peak after the spill scan and before the worker
    /// competes for space. The observer must not join this publication.
    pub fn run_with_admission(
        mut self,
        before_admission: impl FnOnce(usize) -> Result<()>,
    ) -> Result<Installed> {
        let batch = self.upload.batch.clone();
        // Keep this job runnable through the handoff. Otherwise a waiting
        // sibling can observe no workers while staged keys still pin space.
        let (upload, mut lease) = self.upload.execute_with(Crash::None, before_admission)?;
        self.worker
            .commit_uploaded(upload, Crash::None, Some(&mut lease))?;
        debug_assert!(self.worker.publication.frozen.is_empty());
        *batch.rows.write().unwrap() = FrozenRows::Published(Box::new(self.worker));
        drop(lease);
        Ok(Installed { batch })
    }
}
impl Coordinator {
    pub(crate) fn state_credits(&self) -> Result<Credits> {
        Self::reserve_state(&self.state, &self.relation)
    }
    pub(crate) fn resident_bytes(state: &State) -> usize {
        let columns = state.relation["columns"].as_array().map_or(0, Vec::len);
        let descriptors = state
            .files
            .values()
            .map(|f| 512 + f.path.len() + f.delete.as_ref().map_or(0, |d| d.path.len() + 256))
            .sum::<usize>();
        descriptors
            + state
                .additional_positions
                .values()
                .flatten()
                .map(|d| d.path.len() + 256)
                .sum::<usize>()
            + columns * 2048
            + 8192
            + state
                .stats
                .values()
                .map(|st| st.min_pk.len() + st.max_pk.len())
                .sum::<usize>()
    }
    pub(crate) fn reserve_state(state: &State, relation: &Relation) -> Result<Credits> {
        debug_assert_eq!(
            state.relation["columns"].as_array().map(Vec::len),
            Some(relation.columns.len())
        );
        Credits::reserve(Self::state_bytes(state))
    }
    fn state_bytes(state: &State) -> usize {
        let masks = state
            .masks
            .iter()
            .map(|(path, mask)| 256 + path.len() + mask.serialized_size() * 2)
            .sum::<usize>();
        Self::resident_bytes(state) + masks
    }
    pub fn resident_bytes_for_dispatch(&self) -> usize {
        Self::state_bytes(&self.state)
    }
    pub fn dispatch(&mut self, end: u64) -> Result<PublicationJob> {
        ensure!(
            self.publication.frozen.is_empty(),
            EngineError::new("publication already in flight")
        );
        let state_credits = self.state_credits()?;
        let upload = self.freeze(end)?;
        let worker = Coordinator {
            catalog: self.catalog.clone(),
            index: self.index.clone(),
            state: self.state.clone(),
            resident: state_credits,
            relation: self.relation.clone(),
            buffer: Window {
                spool: self.buffer.spool.clone(),
                ..Window::default()
            },
            publication: PublicationCoordinator {
                current_published_batch_id: self.published_batch_id(),
                frozen: self.publication.frozen.clone(),
                checkpoint: self.publication.checkpoint.clone(),
            },
            reset_generation: self.reset_generation,
            truncate: false,
            dirty: false,
            limits: self.limits,
            active: self.active.take(),
            failed: false,
            ack: self.ack,
        };
        Ok(PublicationJob { worker, upload })
    }
    pub fn install(&mut self, installed: Installed) -> Result<()> {
        self.publication.validate(&installed.batch)?;
        self.publication.frozen.pop_front();
        // Dispatch exposes no other handles to this batch. The worker
        // already removed it from its own queue before the handoff.
        let batch = Arc::into_inner(installed.batch)
            .ok_or_raise(|| EngineError::new("shared installed batch"))?;
        let FrozenRows::Published(worker) = batch.rows.into_inner().unwrap() else {
            bail!(EngineError::new("missing published state"))
        };
        self.publication.current_published_batch_id = worker.published_batch_id();
        self.ack = worker.ack;
        self.state = worker.state;
        self.resident = worker.resident;
        if !self.truncate && !self.dirty {
            self.active = worker.active;
        }
        Ok(())
    }
}

fn validate_reset(prior: u64, truncate: bool, next: u64) -> Result<()> {
    ensure!(
        prior.checked_add(u64::from(truncate)) == Some(next),
        EngineError::new("stale reset generation")
    );
    Ok(())
}

#[test]
fn reset_fence_checks_predecessor_independently() {
    assert!(validate_reset(4, false, 4).is_ok());
    assert!(validate_reset(4, false, 5).is_err());
    assert!(validate_reset(4, true, 4).is_err());
    assert!(validate_reset(4, true, 5).is_ok());
    assert!(validate_reset(4, true, 6).is_err());
    assert!(validate_reset(u64::MAX, true, 0).is_err());
}

#[test]
fn truncate_releases_removed_descriptors_on_install() -> Result<()> {
    let dir = tempfile::tempdir().map_err(failure)?;
    let mut c = Coordinator::open(
        Arc::new(postberg_iceberg::LocalFsCatalog::new(dir.path()).map_err(from_exn)?),
        Arc::new(postberg_index::InMemoryPkIndex::default()),
        Some(Relation {
            id: 1,
            namespace: "public".into(),
            name: "items".into(),
            identity: b'd',
            columns: vec![postberg_pg::Column {
                name: "id".into(),
                id: 1,
                oid: 23,
                typmod: -1,
                key: true,
                attnum: 0,
                initial_default: None,
            }],
            attnum_field_ids: Default::default(),
            relfilenode: None,
            pk_attnums: Vec::new(),
        }),
        "slot",
        3,
    )?;
    c.insert(vec![postberg_pg::PgValue::I32(1)])?;
    let uploaded = c.freeze(10)?.execute(Crash::None)?;
    let mut rows = uploaded.batch.rows.write().unwrap();
    let FrozenRows::Staged(upload) = &mut *rows else {
        unreachable!()
    };
    // TRUNCATE visits descriptors without reading their data files.
    for id in 2..=10_000 {
        let mut file = upload.chunks[0].file.clone();
        file.path = format!("{}/data/{id}.parquet", c.catalog.store().root());
        upload.chunks.push(Chunk {
            file,
            keys: KeySet::Memory(vec![EncodedPk::default().i32(id)]),
        });
    }
    drop(rows);
    c.publish_uploaded(uploaded, Crash::None)?;
    assert_eq!(c.state.files.len(), 10_000);
    c.truncate();
    let installed = c.dispatch(20)?.run()?;
    c.install(installed)?;
    assert!(c.state.files.is_empty());
    assert_eq!(c.state.removed.capacity(), 0);
    Ok(())
}

#[test]
fn spilled_key_log_shares_one_fd_caps_retained_bytes_and_bounds_chunk_memory() -> Result<()> {
    let dir = tempfile::tempdir().map_err(failure)?;
    let pool = crate::SpillPool::new(dir.path())?;
    let mut shared = SharedKeyLogFile::new(&pool)?;
    let big_pad = "x".repeat(60_000);

    // 1. P1-1 & P1-2: Append 200 chunks of 60 KiB PKs into ONE shared FD; every chunk's
    // retained_bytes must stay strictly below the 8,192 B per-chunk budget (zero full PKs in RAM).
    let mut logs = Vec::new();
    for c in 0..200i32 {
        let keys: Vec<EncodedPk> = (0..4)
            .map(|j| EncodedPk::default().i32(c * 10 + j).utf8(&big_pad))
            .collect();
        let ks = KeySet::Spilled(shared.append_slice(&keys)?);
        assert!(
            ks.retained_bytes() <= 4096,
            "retained_bytes {} must stay well below 8192 B even for 60 KiB PKs",
            ks.retained_bytes()
        );
        if let KeySet::Spilled(ref l) = ks {
            assert!(Arc::ptr_eq(&l.file, &shared.file));
        }
        assert_eq!(ks.first()?.unwrap(), keys[0]);
        assert_eq!(ks.last()?.unwrap(), keys[3]);
        assert_eq!(ks.position_of(&keys[2])?, Some(2));
        assert_eq!(
            ks.position_of(&EncodedPk::default().i32(c * 10 + 9).utf8(&big_pad))?,
            None
        );
        logs.push((ks, keys));
    }

    // 2. P1-3 & P2-1/P2-2: SpilledKeyWriter with 300 x 60 KiB keys (~18 MiB) must cap
    // for_each_chunk batches by byte budget (<= 4 MiB) and support sparse binary-search lookups.
    let mut del_writer = SpilledKeyWriter::new(&pool)?;
    let del_keys: Vec<EncodedPk> = (0..300i32)
        .map(|i| EncodedPk::default().i32(i * 2).utf8(&big_pad))
        .collect();
    for pk in &del_keys {
        del_writer.push(pk)?;
    }
    let del_set = KeySet::Spilled(del_writer.finish()?);
    assert!(del_set.retained_bytes() <= 4096);
    for (idx, pk) in [0usize, 1, 63, 64, 150, 299]
        .into_iter()
        .map(|i| (i, &del_keys[i]))
    {
        assert_eq!(del_set.position_of(pk)?, Some(idx));
    }
    assert_eq!(
        del_set.position_of(&EncodedPk::default().i32(151).utf8(&big_pad))?,
        None
    );
    let mut chunk_count = 0usize;
    let mut total_seen = 0usize;
    del_set.for_each_chunk(KEY_CHUNK_MAX_KEYS, KEY_CHUNK_MAX_BYTES, |batch| {
        let bytes: usize = batch
            .iter()
            .map(|k| k.0.len() + size_of::<EncodedPk>())
            .sum();
        assert!(
            bytes <= KEY_CHUNK_MAX_BYTES,
            "chunk exceeded 4 MiB byte cap: {bytes}"
        );
        chunk_count += 1;
        total_seen += batch.len();
        Ok(())
    })?;
    assert_eq!(total_seen, del_keys.len());
    assert!(
        chunk_count >= 4,
        "expected byte-bounded chunking, got {chunk_count}"
    );

    // 3. Zero-copy streaming for_each yields exact sequence.
    let mut streamed = 0usize;
    del_set.for_each(|pk| {
        assert_eq!(pk, del_keys[streamed]);
        streamed += 1;
        Ok(())
    })?;
    assert_eq!(streamed, del_keys.len());

    // 4. Corrupt > MAX_PK_LEN length prefix is rejected fail-closed.
    let bad_len = (postberg_index::MAX_PK_LEN as u32 + 1).to_le_bytes();
    assert!(read_spilled_pk(&mut &bad_len[..]).is_err());
    Ok(())
}
