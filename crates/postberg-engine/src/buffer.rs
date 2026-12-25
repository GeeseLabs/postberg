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
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;

use exn::OptionExt;
use exn::bail;
use exn::ensure;
use postberg_index::EncodedPk;
use postberg_index::SpillStore;
use postberg_pg::PgTuple;
use postberg_pg::PgValue as V;
use postberg_pg::Relation;

use crate::EngineError;
use crate::Result;
use crate::checkpoint::CancellationCertificate;
use crate::checkpoint::digest;
use crate::error::failure;
use crate::error::from_exn;

const MAX_KEY_BYTES: usize = 65531;

fn append_key(pk: EncodedPk, name: &str, value: &V) -> Result<EncodedPk> {
    Ok(match value {
        V::I16(x) => pk.i16(*x),
        V::I32(x) | V::Date(x) => pk.i32(*x),
        V::I64(x) | V::Timestamp(x) => pk.i64(*x),
        V::Uuid(x) => pk.uuid(*x),
        V::Text(x) => pk.utf8(x),
        V::Bytes(x) => pk.bytes(x),
        _ => bail!(EngineError::new(format!(
            "null, unresolved, or unsupported key {name}"
        ))),
    })
}
pub fn key(rel: &Relation, row: &PgTuple) -> Result<EncodedPk> {
    ensure!(
        row.len() == rel.columns.len(),
        EngineError::new("row width mismatch")
    );
    let pk_indices = rel.pk_column_indices().map_err(from_exn)?;
    let mut pk = EncodedPk::default();
    for idx in pk_indices {
        let col = &rel.columns[idx];
        pk = append_key(pk, &col.name, &row[idx])?;
    }
    ensure!(!pk.0.is_empty(), EngineError::new("primary key required"));
    Ok(pk)
}
#[derive(Debug, PartialEq, Clone, serde::Serialize, serde::Deserialize)]
pub enum Mutation {
    Insert(PgTuple),
    Update(PgTuple),
    Delete,
}
impl Mutation {
    pub fn row(&self) -> Option<&PgTuple> {
        match self {
            Self::Insert(r) | Self::Update(r) => Some(r),
            Self::Delete => None,
        }
    }
}
pub(crate) const MAX_ROW_BYTES: usize = 64 << 20;

#[derive(Clone)]
struct Entry {
    // None is a cancelled insert. Keep a negative lookup until the whole
    // window retires, including when an older run still contains the row.
    op: Option<Mutation>,
    seqs: Vec<u64>,
    first: u64,
    fingerprint: crate::checkpoint::Hash,
}
pub(crate) fn write_tuple(
    row: &PgTuple,
    mut put: impl FnMut(&[u8]) -> std::io::Result<()>,
) -> Result<()> {
    put(&u32::try_from(row.len()).map_err(failure)?.to_le_bytes()).map_err(failure)?;
    for value in row {
        let mut field = |tag, bytes: &[u8]| {
            put(&[tag]).map_err(failure)?;
            put(bytes).map_err(failure)
        };
        match value {
            V::Null => put(&[0]).map_err(failure)?,
            V::Unchanged => put(&[1]).map_err(failure)?,
            V::Bool(b) => put(&[2, u8::from(*b)]).map_err(failure)?,
            V::I16(x) => field(3, &x.to_le_bytes())?,
            V::I32(x) => field(4, &x.to_le_bytes())?,
            V::I64(x) => field(5, &x.to_le_bytes())?,
            V::F32(x) => field(6, &x.to_le_bytes())?,
            V::F64(x) => field(7, &x.to_le_bytes())?,
            V::Decimal(x) => field(8, &x.to_le_bytes())?,
            V::Text(x) => {
                field(9, &u32::try_from(x.len()).map_err(failure)?.to_le_bytes())?;
                put(x.as_bytes()).map_err(failure)?;
            }
            V::Bytes(x) => {
                field(10, &u32::try_from(x.len()).map_err(failure)?.to_le_bytes())?;
                put(x).map_err(failure)?;
            }
            V::Date(x) => field(11, &x.to_le_bytes())?,
            V::Timestamp(x) => field(12, &x.to_le_bytes())?,
            V::Uuid(x) => field(13, x)?,
        }
    }
    Ok(())
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    let (bytes, rest) = input
        .split_first_chunk()
        .ok_or_raise(|| EngineError::new("short spill field"))?;
    *input = rest;
    Ok(*bytes)
}

pub(crate) fn read_tuple(
    input: &mut &[u8],
    mut charge: impl FnMut(usize) -> Result<()>,
) -> Result<PgTuple> {
    let width = u32::from_le_bytes(take(input)?) as usize;
    ensure!(
        width <= input.len() && width <= MAX_ROW_BYTES / size_of::<V>(),
        EngineError::new("invalid spill width")
    );
    let mut size = width * size_of::<V>();
    charge(size)?;
    let mut row = Vec::with_capacity(width);
    for _ in 0..width {
        let [tag] = take(input)?;
        row.push(match tag {
            0 => V::Null,
            1 => V::Unchanged,
            2 => match take(input)? {
                [0] => V::Bool(false),
                [1] => V::Bool(true),
                _ => bail!(EngineError::new("invalid spill boolean")),
            },
            3 => V::I16(i16::from_le_bytes(take(input)?)),
            4 => V::I32(i32::from_le_bytes(take(input)?)),
            5 => V::I64(i64::from_le_bytes(take(input)?)),
            6 => V::F32(f32::from_le_bytes(take(input)?)),
            7 => V::F64(f64::from_le_bytes(take(input)?)),
            8 => V::Decimal(i128::from_le_bytes(take(input)?)),
            9 | 10 => {
                let len = u32::from_le_bytes(take(input)?) as usize;
                ensure!(
                    len <= MAX_ROW_BYTES - size,
                    EngineError::new("oversized spill row")
                );
                let (bytes, rest) = input
                    .split_at_checked(len)
                    .ok_or_raise(|| EngineError::new("short spill payload"))?;
                *input = rest;
                size += len;
                charge(len)?;
                if tag == 9 {
                    V::Text(std::str::from_utf8(bytes).map_err(failure)?.to_owned())
                } else {
                    V::Bytes(bytes.to_vec())
                }
            }
            11 => V::Date(i32::from_le_bytes(take(input)?)),
            12 => V::Timestamp(i64::from_le_bytes(take(input)?)),
            13 => V::Uuid(take(input)?),
            _ => bail!(EngineError::new("invalid spill field tag")),
        });
    }
    Ok(row)
}

impl Entry {
    fn copy_credits(&self, key: &EncodedPk) -> Result<crate::Credits> {
        crate::Credits::reserve(
            256 + key.0.len()
                + self.seqs.len() * 8
                + self
                    .op
                    .as_ref()
                    .and_then(Mutation::row)
                    .map_or(0, row_bytes),
        )
    }

    // Private temporary file, little endian. Stream directly into the shared
    // BufWriter. Even the widest fixed field (tag + i128) fits in one V slot,
    // as does a variable field's tag + u32 length. Thus the encoded row is
    // at most row_bytes, independent of byte values or UTF-8 escaping.
    fn write(&self, out: &mut impl std::io::Write) -> Result<u64> {
        let mut len = 0;
        let mut put = |bytes: &[u8]| -> std::io::Result<()> {
            out.write_all(bytes)?;
            len += bytes.len() as u64;
            Ok(())
        };
        put(&self.first.to_le_bytes()).map_err(failure)?;
        put(&self.fingerprint).map_err(failure)?;
        put(&u32::try_from(self.seqs.len())
            .map_err(failure)?
            .to_le_bytes())
        .map_err(failure)?;
        for seq in &self.seqs {
            put(&seq.to_le_bytes()).map_err(failure)?;
        }
        let (kind, row) = match &self.op {
            None => (0, None),
            Some(Mutation::Delete) => (1, None),
            Some(Mutation::Insert(row)) => (2, Some(row)),
            Some(Mutation::Update(row)) => (3, Some(row)),
        };
        put(&[kind]).map_err(failure)?;
        if let Some(row) = row {
            write_tuple(row, &mut put)?;
        }
        Ok(len)
    }

    fn decode(mut input: &[u8], mut charge: impl FnMut(usize) -> Result<()>) -> Result<Self> {
        let first = u64::from_le_bytes(take(&mut input)?);
        let fingerprint = take(&mut input)?;
        let count = u32::from_le_bytes(take(&mut input)?) as usize;
        ensure!(
            count <= input.len() / 8,
            EngineError::new("invalid spill sequence count")
        );
        charge(256 + count * 8)?;
        let mut seqs = Vec::with_capacity(count);
        for _ in 0..count {
            seqs.push(u64::from_le_bytes(take(&mut input)?));
        }
        let [kind] = take(&mut input)?;
        let op = match kind {
            0 => None,
            1 => Some(Mutation::Delete),
            2 | 3 => {
                let row = read_tuple(&mut input, &mut charge)?;
                Some(if kind == 2 {
                    Mutation::Insert(row)
                } else {
                    Mutation::Update(row)
                })
            }
            _ => bail!(EngineError::new("invalid spill mutation")),
        };
        ensure!(input.is_empty(), EngineError::new("trailing spill data"));
        Ok(Self {
            op,
            seqs,
            first,
            fingerprint,
        })
    }
}
const SPOOL_TMP_PREFIX: &str = ".postberg-tmp-";
const SPOOL_LOCK_FILE: &str = ".postberg-spool-v1.lock";
const LEGACY_SPOOL_LOCK_FILE: &str = ".postberg.lock";
const SPOOL_LOCK_MAGIC: &[u8] = b"postberg-spool-v1\n";

fn lock_spool_gc_barrier(parent: &Path) -> Result<std::fs::File> {
    // Lock the spool directory descriptor itself via OS advisory flock so
    // directory creation and stale reclamation are serialized without leaving
    // any extra lock file inside `spool_dir`.
    let dir = std::fs::File::open(parent).map_err(failure)?;
    dir.lock().map_err(failure)?;
    Ok(dir)
}

/// Temporary directory guarded by an OS advisory lock file and an explicit
/// Postberg ownership marker so startup recovery can safely reclaim staging
/// directories left behind by crashed processes without touching active runs
/// or unrelated applications' temporary directories.
pub struct LockedTempDir {
    _lock: Option<std::fs::File>,
    dir: tempfile::TempDir,
}

impl LockedTempDir {
    /// Create a locked Postberg-owned temporary directory inside `parent`.
    /// Serialized against [`sweep_stale_spool_dirs`] via the parent spool
    /// barrier lock so a sweeper can never observe an unlocked directory
    /// between creation and lock acquisition.
    pub fn new_in(parent: &Path) -> Result<Self> {
        let _barrier = lock_spool_gc_barrier(parent)?;
        let dir = tempfile::Builder::new()
            .prefix(SPOOL_TMP_PREFIX)
            .tempdir_in(parent)
            .map_err(failure)?;
        let lock_path = dir.path().join(SPOOL_LOCK_FILE);
        let mut lock = std::fs::File::options()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .map_err(failure)?;
        lock.try_lock().map_err(failure)?;
        lock.write_all(SPOOL_LOCK_MAGIC).map_err(failure)?;
        lock.flush().map_err(failure)?;
        Ok(Self {
            _lock: Some(lock),
            dir,
        })
    }

    /// Create a locked temporary directory in the system temporary directory.
    pub fn new() -> Result<Self> {
        let dir = tempfile::Builder::new()
            .prefix(SPOOL_TMP_PREFIX)
            .tempdir()
            .map_err(failure)?;
        Ok(Self { _lock: None, dir })
    }

    pub fn path(&self) -> &Path {
        self.dir.path()
    }
}

/// Reclaim stale Postberg-owned staging directories left inside `spool_dir` by
/// prior crashed runs while skipping any directory actively locked by a live
/// process and never touching unrelated directories that lack Postberg's
/// ownership marker.
pub fn sweep_stale_spool_dirs(spool_dir: &Path) -> Result<usize> {
    if !spool_dir.exists() {
        return Ok(0);
    }
    let _barrier = lock_spool_gc_barrier(spool_dir)?;
    let entries = match std::fs::read_dir(spool_dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(failure(err)),
    };
    let mut removed = 0usize;
    for entry in entries {
        let entry = entry.map_err(failure)?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let is_v1_name = name_str.starts_with(SPOOL_TMP_PREFIX);
        let is_legacy_name = name_str.starts_with(".tmp");
        if !is_v1_name && !is_legacy_name {
            continue;
        }
        let path = entry.path();
        let file_type = match entry.file_type() {
            Ok(ft) => ft,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(failure(err)),
        };
        if !file_type.is_dir() {
            continue;
        }
        // Require an explicit Postberg ownership lock marker before deleting;
        // never touch arbitrary `.tmp*` directories created by other tools.
        let v1_lock = path.join(SPOOL_LOCK_FILE);
        let legacy_lock = path.join(LEGACY_SPOOL_LOCK_FILE);
        let (lock_path, require_magic) = if v1_lock.exists() {
            (v1_lock, true)
        } else if is_legacy_name && legacy_lock.exists() {
            (legacy_lock, false)
        } else {
            continue;
        };
        let mut held_lock = match std::fs::File::options()
            .read(true)
            .write(true)
            .open(&lock_path)
        {
            Ok(file) => file,
            Err(_) => continue,
        };
        if held_lock.try_lock().is_err() {
            // Actively owned by a live process; leave untouched.
            continue;
        }
        if require_magic {
            let mut buf = [0u8; 32];
            let n = match held_lock.read(&mut buf) {
                Ok(n) => n,
                Err(_) => continue,
            };
            if &buf[..n] != SPOOL_LOCK_MAGIC {
                continue;
            }
        }
        // Retain `held_lock` across the entire recursive deletion so no peer
        // can race on this directory before unlink finishes.
        match std::fs::remove_dir_all(&path) {
            Ok(()) => removed += 1,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(failure(err)),
        }
        drop(held_lock);
    }
    Ok(removed)
}

/// One lazy index per replication loop. Only live overlays retain the
/// database and its reservation. Each (table, overlay) gets a unique
/// four-byte handle, leaving the full 65,531 bytes available to the PK.
#[derive(Clone)]
pub struct SpillPool {
    pub(crate) dir: PathBuf,
    index: Arc<Mutex<Weak<SpillIndex>>>,
}

impl SpillPool {
    pub fn new(dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir).map_err(failure)?;
        Ok(Self {
            dir: dir.to_owned(),
            index: Default::default(),
        })
    }

    fn scope(&self) -> Result<Spill> {
        let mut current = self.index.lock().unwrap();
        let index = if let Some(index) = current.upgrade() {
            index
        } else {
            // 4 MiB shared SST block/filter cache + up to 4 MiB compaction/filter scratch.
            let reservation = crate::Credits::reserve(8 << 20)?;
            let tmp = LockedTempDir::new_in(&self.dir)?;
            let store = SpillStore::open(tmp.path(), 4 << 20).map_err(from_exn)?;
            let index = Arc::new(SpillIndex {
                store,
                next_scope: Mutex::new(0),
                _credits: reservation,
                _dir: tmp,
            });
            *current = Arc::downgrade(&index);
            index
        };
        let scope = {
            let mut next = index.next_scope.lock().unwrap();
            *next = next
                .checked_add(1)
                .ok_or_raise(|| EngineError::new("spill scope exhausted"))?;
            *next
        };
        Ok(Spill {
            scope,
            index,
            data: Mutex::new(tempfile::tempfile_in(&self.dir).map_err(failure)?),
            offset: 0,
        })
    }
}

struct SpillIndex {
    store: SpillStore,
    next_scope: Mutex<u32>,
    _credits: crate::Credits,
    _dir: LockedTempDir,
}

struct Spill {
    scope: u32,
    index: Arc<SpillIndex>,
    // Large values never enter the SST index. Closing the scope reclaims both
    // its private append-only payload file and its immutable SST run-groups in O(1).
    data: Mutex<std::fs::File>,
    offset: u64,
}
impl Drop for Spill {
    fn drop(&mut self) {
        self.index.store.drop_scope(self.scope);
    }
}
impl Spill {
    // The sorted pointer index also sizes the final, consolidated window.
    // A cancellation has no index entry. A delete has one, with zero row bytes.
    fn row_size(ptr: &[u8]) -> Result<Option<usize>> {
        ensure!(ptr.len() == 20, EngineError::new("invalid spill pointer"));
        let size = u32::from_le_bytes(ptr[16..].try_into().map_err(failure)?);
        ensure!(
            size == u32::MAX || size as usize <= MAX_ROW_BYTES,
            EngineError::new("invalid spill size")
        );
        Ok((size != u32::MAX).then_some(size as usize))
    }
    fn read(
        &self,
        ptr: &[u8],
        reserved: Option<&crate::Credits>,
    ) -> Result<(Entry, crate::Credits)> {
        use std::io::Read;
        use std::io::Seek;
        use std::io::SeekFrom;
        let size = Self::row_size(ptr)?;
        let off = u64::from_le_bytes(ptr[..8].try_into().map_err(failure)?);
        let len = u64::from_le_bytes(ptr[8..16].try_into().map_err(failure)?);
        ensure!(
            off.checked_add(len).is_some_and(|end| end <= self.offset),
            EngineError::new("truncated spill")
        );
        let mut data = self.data.lock().unwrap();
        data.seek(SeekFrom::Start(off)).map_err(failure)?;
        // Only the decoded entry escapes read(). The serialized buffer and
        // its credits must be gone before visit() can re-spill the row.
        let len = usize::try_from(len).map_err(failure)?;
        let mut decoded = crate::Credits::default();
        let mut scratch = crate::Credits::default();
        // During staging the encoded and decoded copies share the worker's
        // row budget. One MiB covers both headers and the sequence history
        // (at most 8192 commits). The encoded copy dies before write_data.
        let mut remaining = if let Some(lease) = reserved {
            let limit = 2 * size.unwrap_or(0) + (1 << 20);
            ensure!(
                limit <= lease.bytes() && len <= limit,
                EngineError::new("spill exceeds staging reservation")
            );
            Some(limit - len)
        } else {
            scratch.grow(len)?;
            None
        };
        let mut bytes = vec![0; len];
        data.read_exact(&mut bytes).map_err(failure)?;
        let entry = Entry::decode(&bytes, |n| {
            if let Some(left) = &mut remaining {
                *left = left
                    .checked_sub(n)
                    .ok_or_raise(|| EngineError::new("spill exceeds staging reservation"))?;
                Ok(())
            } else {
                decoded.grow(n)
            }
        })?;
        ensure!(
            entry.op.as_ref().map(|op| op.row().map_or(0, row_bytes)) == size,
            EngineError::new("spill size mismatch")
        );
        Ok((entry, decoded))
    }
}
#[derive(Default)]
pub(crate) struct MemTable {
    hot: BTreeMap<EncodedPk, Entry>,
    spill: Option<Spill>,
    pub bytes: usize,
    credits: crate::Credits,
}
#[derive(Debug)]
pub(crate) enum RowLookup {
    Present(PgTuple, crate::Credits),
    Deleted,
    Miss,
}

impl MemTable {
    // Move the hot history into the transaction. Replay failure poisons
    // the entire window, so no rollback copy is necessary.
    fn take(&mut self, key: &EncodedPk) -> Result<Option<(Entry, crate::Credits)>> {
        if let Some(entry) = self.hot.remove(key) {
            return Ok(Some((entry, Default::default())));
        }
        self.lookup(key)
    }
    fn lookup(&self, key: &EncodedPk) -> Result<Option<(Entry, crate::Credits)>> {
        if let Some(entry) = self.hot.get(key) {
            let guard = entry.copy_credits(key)?;
            return Ok(Some((entry.clone(), guard)));
        }
        let Some(spill) = &self.spill else {
            return Ok(None);
        };
        spill
            .index
            .store
            .get(spill.scope, &key.0)
            .map_err(from_exn)?
            .map(|v| spill.read(&v, None))
            .transpose()
    }
    pub(crate) fn lookup_row(&self, key: &EncodedPk) -> Result<RowLookup> {
        let Some((e, credits)) = self.lookup(key)? else {
            return Ok(RowLookup::Miss);
        };
        Ok(match e.op {
            Some(Mutation::Insert(row) | Mutation::Update(row)) => RowLookup::Present(row, credits),
            Some(Mutation::Delete) | None => RowLookup::Deleted,
        })
    }
    pub fn resolve(&self, key: &EncodedPk) -> Result<Option<(PgTuple, crate::Credits)>> {
        match self.lookup_row(key)? {
            RowLookup::Present(row, credits) => Ok(Some((row, credits))),
            RowLookup::Deleted => bail!(EngineError::new("TOAST after tombstone")),
            RowLookup::Miss => Ok(None),
        }
    }
    fn spill(&mut self, pool: &SpillPool) -> Result<()> {
        if self.spill.is_none() {
            self.spill = Some(pool.scope()?);
        }
        use std::io::Seek;
        use std::io::SeekFrom;
        use std::io::Write;
        let spill = self.spill.as_mut().unwrap();
        let file = spill.data.get_mut().unwrap();
        file.seek(SeekFrom::Start(spill.offset)).map_err(failure)?;
        let scratch = crate::Credits::reserve(8192)?;
        let mut out = std::io::BufWriter::with_capacity(scratch.bytes(), file);
        let mut run = Vec::with_capacity(self.hot.len());
        for (key, e) in std::mem::take(&mut self.hot) {
            let len = e.write(&mut out)?;
            let mut ptr = [0; 20];
            ptr[..8].copy_from_slice(&spill.offset.to_le_bytes());
            ptr[8..16].copy_from_slice(&len.to_le_bytes());
            let size =
                e.op.as_ref()
                    .map_or(u32::MAX, |op| op.row().map_or(0, row_bytes) as u32);
            ptr[16..].copy_from_slice(&size.to_le_bytes());
            run.push((key, ptr));
            spill.offset += len;
        }
        out.flush().map_err(failure)?;
        spill
            .index
            .store
            .write_sorted_run(spill.scope, run.iter().map(|(k, p)| (k.0.as_slice(), *p)))
            .map_err(from_exn)?;
        drop(run);
        self.bytes = 0;
        self.credits = Default::default();
        Ok(())
    }
    pub fn sizes(&self, mut visit: impl FnMut(usize, usize) -> Result<()>) -> Result<()> {
        if let Some(spill) = &self.spill {
            ensure!(self.hot.is_empty(), EngineError::new("unsealed spill"));
            for item in spill
                .index
                .store
                .iter_scope(spill.scope)
                .map_err(from_exn)?
            {
                let (k, v) = item.map_err(from_exn)?;
                if let Some(size) = Spill::row_size(&v)? {
                    visit(k.len(), size)?;
                }
            }
        } else {
            for (k, entry) in &self.hot {
                if let Some(op) = &entry.op {
                    visit(k.0.len(), op.row().map_or(0, row_bytes))?;
                }
            }
        }
        Ok(())
    }
    // The sorted SST merge iterator deduplicates runs by key with newest-write
    // precedence. The caller only ever holds one output chunk of row values.
    fn visit(
        &self,
        reserved: Option<&crate::Credits>,
        mut f: impl FnMut(EncodedPk, Entry) -> Result<()>,
    ) -> Result<()> {
        if let Some(spill) = &self.spill {
            ensure!(self.hot.is_empty(), EngineError::new("unsealed spill"));
            for item in spill
                .index
                .store
                .iter_scope(spill.scope)
                .map_err(from_exn)?
            {
                let (k, v) = item.map_err(from_exn)?;
                let (entry, _entry_credits) = spill.read(&v, reserved)?;
                let _key = reserved
                    .is_none()
                    .then(|| crate::Credits::reserve(k.len()))
                    .transpose()?;
                f(EncodedPk(k), entry)?;
            }
        } else {
            for (k, v) in &self.hot {
                let _copy = reserved.is_none().then(|| v.copy_credits(k)).transpose()?;
                f(k.clone(), v.clone())?;
            }
        }
        Ok(())
    }
    pub fn project_rows(
        &mut self,
        old: &Relation,
        new: &Relation,
        spool: Option<&(SpillPool, usize)>,
    ) -> Result<(usize, usize)> {
        let project_entry = |entry: &mut Entry| -> Result<usize> {
            match &mut entry.op {
                Some(Mutation::Insert(row) | Mutation::Update(row)) => {
                    *row = new.project_tuple(old, row).map_err(from_exn)?;
                    Ok(row_bytes(row))
                }
                _ => Ok(0),
            }
        };
        let entry_mem = |key: &EncodedPk, entry: &Entry| -> usize {
            key.0.len()
                + 256
                + entry
                    .op
                    .as_ref()
                    .and_then(Mutation::row)
                    .map_or(0, row_bytes)
                + entry.seqs.capacity() * 8
        };
        let mut largest = 0usize;
        let mut payload = 0usize;
        if self.spill.is_none() {
            let mut total = 0usize;
            for (k, entry) in &mut self.hot {
                let sz = project_entry(entry)?;
                largest = largest.max(sz);
                payload = payload.saturating_add(sz);
                total = total.saturating_add(entry_mem(k, entry));
            }
            if total > self.credits.bytes() {
                self.credits.grow(total - self.credits.bytes())?;
            } else if total < self.credits.bytes() {
                drop(self.credits.split(self.credits.bytes() - total)?);
            }
            self.bytes = total;
            return Ok((largest, payload));
        }
        let (pool, threshold) = spool.ok_or_raise(|| EngineError::new("missing spill pool"))?;
        if !self.hot.is_empty() {
            self.spill(pool)?;
        }
        let mut next = MemTable::default();
        self.visit(None, |k, mut entry| {
            let sz = project_entry(&mut entry)?;
            largest = largest.max(sz);
            payload = payload.saturating_add(sz);
            let mem = entry_mem(&k, &entry);
            next.credits.grow(mem)?;
            next.bytes = next.bytes.saturating_add(mem);
            next.hot.insert(k, entry);
            if next.bytes >= *threshold {
                next.spill(pool)?;
            }
            Ok(())
        })?;
        if !next.hot.is_empty() {
            next.spill(pool)?;
        }
        *self = next;
        Ok((largest, payload))
    }
    pub fn consolidated(
        &self,
        lease: &crate::Credits,
        mut f: impl FnMut(EncodedPk, Mutation) -> Result<()>,
    ) -> Result<()> {
        self.visit(Some(lease), |key, e| {
            if let Some(op) = e.op {
                f(key, op)
            } else {
                Ok(())
            }
        })
    }
}

#[derive(Default)]
pub(crate) struct Window {
    pub active: MemTable,
    pub(crate) tx: MemTable,
    pub(crate) seq: u64,
    pub(crate) end: u64,
    pub commits: Vec<u64>,
    pub index_upper_bound: usize,
    pub largest: usize,
    pub payload: usize,
    pub certificate_bytes: usize,
    pub certificate_credits: crate::Credits,
    pub cancellations: Vec<CancellationCertificate>,
    pub spool: Option<(SpillPool, usize)>,
    pub spilled: bool,
}
// The sequencer owns all mutable windows in a spill pool. Reserve space
// for a full TOAST expansion, both keys of a rekey and their histories
// before decoding a mutation. Frozen windows remain separately credited.
pub const MUTATION_HEADROOM: usize = MAX_ROW_BYTES + (1 << 20);

impl crate::Coordinator {
    // Use the production PK encoder, without decoding any non-key values.
    // Spooling must not reject an aborted or already durable transaction.
    // An unresolved key is conservatively charged at the maximum PK width.
    pub fn index_entry_bound(&self, tuple: &postberg_pg::Tuple) -> usize {
        if tuple.len() != self.relation().columns.len() {
            return crate::index_entry_bytes(MAX_KEY_BYTES);
        }
        let pk = self
            .relation()
            .pk_column_indices()
            .map_err(from_exn)
            .and_then(|indices| {
                indices
                    .into_iter()
                    .try_fold(EncodedPk::default(), |pk, idx| {
                        let col = &self.relation().columns[idx];
                        let val = col.value(&tuple[idx]).map_err(from_exn)?;
                        append_key(pk, &col.name, &val)
                    })
            });
        crate::index_entry_bytes(pk.map_or(MAX_KEY_BYTES, |pk| pk.0.len()))
    }
    pub fn overlay_bytes(&self) -> usize {
        self.buffer.tx.bytes + self.buffer.active.bytes
    }

    pub fn spill_overlay(&mut self) -> Result<()> {
        self.buffer.spill_overlay()
    }
}

impl Window {
    pub fn reclaim(&mut self) -> Result<bool> {
        if self.spool.is_none() || self.tx.bytes + self.active.bytes == 0 {
            return Ok(false);
        }
        self.spill_overlay()?;
        Ok(true)
    }
    fn spill_overlay(&mut self) -> Result<()> {
        let (pool, _) = self
            .spool
            .as_ref()
            .ok_or_raise(|| EngineError::new("missing spill pool"))?;
        if self.tx.bytes > 0 {
            self.tx.spill(pool)?;
        }
        if self.active.bytes > 0 {
            self.active.spill(pool)?;
        }
        self.spilled = true;
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.tx.hot.is_empty()
            && self.tx.spill.is_none()
            && self.active.hot.is_empty()
            && self.active.spill.is_none()
    }
    pub fn project_rows(&mut self, old: &Relation, new: &Relation) -> Result<()> {
        if self.is_empty() {
            return Ok(());
        }
        let spool = self.spool.clone();
        let (l1, p1) = self.active.project_rows(old, new, spool.as_ref())?;
        let (l2, p2) = self.tx.project_rows(old, new, spool.as_ref())?;
        self.largest = self.largest.max(l1.max(l2));
        self.payload = self.payload.max(p1.saturating_add(p2));
        Ok(())
    }
    pub fn begin(&mut self, seq: u64, end: u64) {
        self.seq = seq;
        self.end = end;
    }
    pub(crate) fn lookup_row(&self, pk: &EncodedPk) -> Result<RowLookup> {
        match self.tx.lookup_row(pk)? {
            RowLookup::Miss => self.active.lookup_row(pk),
            found => Ok(found),
        }
    }
    pub fn resolve(&self, pk: &EncodedPk) -> Result<Option<(PgTuple, crate::Credits)>> {
        match self.lookup_row(pk)? {
            RowLookup::Present(row, credits) => Ok(Some((row, credits))),
            RowLookup::Deleted => bail!(EngineError::new("TOAST after tombstone")),
            RowLookup::Miss => Ok(None),
        }
    }
    pub fn push(&mut self, key: EncodedPk, op: Mutation) -> Result<()> {
        ensure!(
            key.0.len() <= MAX_KEY_BYTES,
            EngineError::new("PK exceeds index limit")
        );
        self.index_upper_bound = self
            .index_upper_bound
            .saturating_add(crate::index_entry_bytes(key.0.len()));
        let current = self.tx.take(&key)?;
        // An independently spilled active window can release its credits
        // before this transaction seals. Only reuse charges in this tx.
        let from_tx = current.is_some();
        let prev = match current {
            Some(e) => Some(e),
            None => self.active.take(&key)?,
        };
        let (prev, _decode) = prev.unzip();
        let in_tx_ram = from_tx && _decode.as_ref().is_some_and(|c| c.is_empty());
        let prior_entry_bytes = if in_tx_ram {
            prev.as_ref().map_or(0, |e| {
                key.0.len()
                    + 256
                    + e.op.as_ref().and_then(Mutation::row).map_or(0, row_bytes)
                    + e.seqs.capacity() * 8
            })
        } else {
            0
        };
        let mut entry = prev
            .filter(|e| e.op.is_some() || !e.seqs.is_empty())
            .unwrap_or_else(|| Entry {
                op: None,
                seqs: vec![],
                first: self.end,
                fingerprint: digest(&key.0),
            });
        if entry.seqs.last() != Some(&self.seq) {
            entry.seqs.push(self.seq);
        }
        let kind = match op {
            Mutation::Insert(_) => 1,
            Mutation::Update(_) => 2,
            Mutation::Delete => 3,
        };
        let mut bytes = entry.fingerprint.to_vec();
        bytes.extend(self.seq.to_be_bytes());
        bytes.push(kind);
        entry.fingerprint = digest(&bytes);
        let size = op.row().map_or(0, row_bytes);
        ensure!(size <= MAX_ROW_BYTES, EngineError::new("oversized row"));
        self.largest = self.largest.max(size);
        self.payload = self.payload.saturating_add(size);
        use Mutation::*;
        entry.op = match (entry.op, op) {
            (Some(Insert(_)), Delete) => None,
            (Some(Insert(_)), Update(row)) => Some(Insert(row)),
            (Some(Delete | Update(_)), Insert(row)) => Some(Update(row)),
            (_, op) => Some(op),
        };
        let new_entry_bytes = key.0.len()
            + 256
            + entry
                .op
                .as_ref()
                .and_then(Mutation::row)
                .map_or(0, row_bytes)
            + entry.seqs.capacity() * 8;
        if new_entry_bytes >= prior_entry_bytes {
            let delta = new_entry_bytes - prior_entry_bytes;
            self.tx.credits.grow(delta)?;
            self.tx.bytes += delta;
        } else {
            let release = (prior_entry_bytes - new_entry_bytes).min(self.tx.credits.bytes());
            if release > 0 {
                drop(self.tx.credits.split(release)?);
            }
            self.tx.bytes = self
                .tx
                .bytes
                .saturating_sub(prior_entry_bytes - new_entry_bytes);
        }
        self.tx.hot.insert(key, entry);
        if let Some((pool, limit)) = &self.spool
            && self.tx.bytes >= *limit
        {
            self.tx.spill(pool)?;
        }
        Ok(())
    }
    pub fn seal(&mut self, binding: &str, generation: (u32, u64)) -> Result<()> {
        let mut tx = std::mem::take(&mut self.tx);
        if tx.hot.is_empty() && tx.spill.is_none() && self.commits.last() == Some(&self.seq) {
            return Ok(());
        }
        if tx.spill.is_some() {
            tx.spill(&self.spool.as_ref().unwrap().0)?;
        }
        if self.seq != 0 && self.commits.last() != Some(&self.seq) {
            self.commits.push(self.seq);
        }
        self.seq = 0;
        let mut certificate = |e: &mut Entry| -> Result<()> {
            if e.op.is_some() {
                return Ok(());
            }
            // Keep every contributing sequence until the sequencer checks
            // its pending obligation against the canonical commit log.
            // Retire this entire window as one group, never a subset of it.
            if self.cancellations.is_empty() {
                let cert = CancellationCertificate {
                    table_binding_id: binding.to_string(),
                    generation,
                    key_ops_digest: [0; 32],
                    cancelled_count: 0,
                    contributing_commit_seqs: Vec::new(),
                    min_lsn: e.first,
                    max_lsn: self.end,
                };
                self.certificate_bytes = cert.charge();
                self.certificate_credits.grow(self.certificate_bytes * 2)?;
                self.cancellations.push(cert);
            }
            let cert = &mut self.cancellations[0];
            ensure!(
                cert.generation == generation && cert.table_binding_id == binding,
                EngineError::new("cancellation window changed generation")
            );
            cert.accumulate(e.fingerprint, 1)?;
            cert.min_lsn = cert.min_lsn.min(e.first);
            cert.max_lsn = self.end;
            for seq in std::mem::take(&mut e.seqs) {
                if let Err(i) = cert.contributing_commit_seqs.binary_search(&seq) {
                    self.certificate_bytes += 24;
                    ensure!(
                        self.certificate_bytes <= 32 << 20,
                        EngineError::new("cancellation capacity exceeded")
                    );
                    self.certificate_credits.grow(2 * 24)?;
                    cert.contributing_commit_seqs.insert(i, seq);
                }
            }
            Ok(())
        };
        if tx.spill.is_none() && self.active.spill.is_none() {
            self.active.credits.absorb(tx.credits);
            self.active.bytes += tx.bytes;
            for (k, mut e) in tx.hot {
                certificate(&mut e)?;
                self.active.hot.insert(k, e);
            }
        } else {
            let (pool, limit) = self
                .spool
                .as_ref()
                .ok_or_raise(|| EngineError::new("missing spool directory"))?;
            self.active.spill(pool)?;
            tx.visit(None, |k, mut e| {
                certificate(&mut e)?;
                let charge = k.0.len()
                    + 256
                    + e.seqs.capacity() * 8
                    + e.op.as_ref().and_then(Mutation::row).map_or(0, row_bytes);
                self.active.credits.grow(charge)?;
                self.active.bytes += charge;
                self.active.hot.insert(k, e);
                if self.active.bytes >= *limit {
                    self.active.spill(pool)?;
                }
                Ok(())
            })?;
            self.active.spill(pool)?;
            self.spilled = true;
        }
        Ok(())
    }
    pub fn clear(&mut self) {
        *self = Self {
            spool: self.spool.take(),
            ..Default::default()
        };
    }
}
pub(crate) fn row_bytes(row: &PgTuple) -> usize {
    row.iter()
        .map(|v| {
            std::mem::size_of::<V>()
                + match v {
                    V::Text(s) => s.len(),
                    V::Bytes(b) => b.len(),
                    _ => 0,
                }
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spill_scopes_retire_independently() -> Result<()> {
        let dir = tempfile::tempdir().map_err(failure)?;
        let pool = SpillPool::new(dir.path())?;
        let scope = || Window {
            spool: Some((pool.clone(), 1)),
            ..Default::default()
        };
        let key = EncodedPk(vec![0xff; 65531]);
        let mut a = scope();
        let mut b = scope();
        a.begin(1, 10);
        b.begin(1, 10);
        a.push(key.clone(), Mutation::Insert(vec![V::I32(1)]))?;
        b.push(key.clone(), Mutation::Insert(vec![V::I32(2)]))?;
        let index = a.tx.spill.as_ref().unwrap().index.clone();
        assert!(Arc::ptr_eq(&index, &b.tx.spill.as_ref().unwrap().index));
        assert_eq!(index._credits.bytes(), 8 << 20);
        let tx = a.tx.spill.as_ref().unwrap().scope;
        a.seal("1:1", (1, 0))?;
        assert!(index.store.scope_is_empty(tx));
        assert_eq!(index.store.total_live_keys().map_err(from_exn)?, 2);
        b.clear();
        assert_eq!(index.store.total_live_keys().map_err(from_exn)?, 1);
        assert_eq!(a.resolve(&key)?.unwrap().0, [V::I32(1)]);
        drop(a);
        assert_eq!(index.store.total_live_keys().map_err(from_exn)?, 0);
        drop(index);
        assert!(dir.path().read_dir().map_err(failure)?.next().is_none());
        Ok(())
    }

    #[test]
    fn aggregate_proof_is_stable_across_spill_and_overlapping_histories() -> Result<()> {
        let dir = tempfile::tempdir().map_err(failure)?;
        let run = |limit| -> Result<CancellationCertificate> {
            let mut window = Window {
                spool: Some((SpillPool::new(dir.path())?, limit)),
                ..Default::default()
            };
            let key = |id| EncodedPk::default().i32(id);
            window.begin(1, 10);
            window.push(key(1), Mutation::Insert(vec![V::I32(1)]))?;
            window.push(key(2), Mutation::Insert(vec![V::I32(2)]))?;
            window.seal("1:1", (1, 0))?;
            window.begin(2, 20);
            window.push(key(2), Mutation::Delete)?;
            window.seal("1:1", (1, 0))?;
            window.begin(4, 40);
            window.push(key(1), Mutation::Delete)?;
            window.seal("1:1", (1, 0))?;
            assert_eq!(window.cancellations.len(), 1);
            let cert = window.cancellations.pop().unwrap();
            assert_eq!(cert.cancelled_count, 2);
            assert_eq!(cert.contributing_commit_seqs, [1, 2, 4]);
            assert_eq!((cert.min_lsn, cert.max_lsn), (10, 40));
            assert_eq!(cert.charge(), window.certificate_bytes);
            assert!(cert.valid_range());
            Ok(cert)
        };
        assert_eq!(run(1)?.key_ops_digest, run(8 << 20)?.key_ops_digest);
        Ok(())
    }

    #[test]
    fn spill_at_row_limit_preserves_all_value_tags_and_exact_credits() -> Result<()> {
        let expected = vec![
            V::Null,
            V::Unchanged,
            V::Bool(true),
            V::Bool(false),
            V::I16(i16::MIN),
            V::I32(-7),
            V::I64(i64::MAX),
            V::Decimal(i128::MIN),
            V::Date(-1),
            V::Timestamp(i64::MIN),
            V::Uuid([0xff; 16]),
            V::Text("\0\n\\雪".into()),
        ];
        let mut row = expected.clone();
        row.extend([V::F32(-0.0), V::F64(f64::from_bits(0x7ff8_0000_0000_0042))]);
        let width = MAX_ROW_BYTES - row_bytes(&row) - size_of::<V>();
        row.push(V::Bytes(vec![0xff; width]));
        assert_eq!(row_bytes(&row), MAX_ROW_BYTES);
        let dir = tempfile::tempdir().map_err(failure)?;
        let mut window = Window {
            spool: Some((SpillPool::new(dir.path())?, 8 << 20)),
            ..Default::default()
        };
        window.begin(7, 11);
        let key = EncodedPk::default().i32(1);
        window.push(key.clone(), Mutation::Update(row))?;
        let spill = window.tx.spill.as_ref().unwrap();
        // 45 header bytes, one sequence, a u32 column count and the row.
        assert!((width as u64..=MAX_ROW_BYTES as u64 + 57).contains(&spill.offset));
        // Publication can size from pointers alone. The local read limit
        // includes both representations, even at the decoded row ceiling.
        let mut sizes = vec![];
        window.tx.sizes(|k, size| {
            sizes.push((k, size));
            Ok(())
        })?;
        assert_eq!(sizes, [(4, MAX_ROW_BYTES)]);
        let staging = crate::Credits::reserve(2 * MAX_ROW_BYTES + (1 << 20))?;
        window.tx.consolidated(&staging, |pk, op| {
            assert_eq!(pk, key);
            assert_eq!(row_bytes(op.row().unwrap()), MAX_ROW_BYTES);
            Ok(())
        })?;
        drop(staging);
        let (entry, credits) = window.tx.lookup(&key)?.unwrap();
        assert_eq!(credits.bytes(), 256 + 8 + MAX_ROW_BYTES);
        assert_eq!(entry.seqs, [7]);
        assert_eq!(entry.first, 11);
        let Some(Mutation::Update(mut row)) = entry.op else {
            panic!("missing update");
        };
        assert!(
            matches!(row.pop(), Some(V::Bytes(b)) if b.len() == width && b.iter().all(|&x| x == 0xff))
        );
        assert!(matches!(row.pop(), Some(V::F64(x)) if x.to_bits() == 0x7ff8_0000_0000_0042));
        assert!(matches!(row.pop(), Some(V::F32(x)) if x.to_bits() == (-0.0f32).to_bits()));
        assert_eq!(row, expected);
        Ok(())
    }

    #[test]
    fn locked_tempdir_and_stale_spool_sweep_preserve_active_and_unrelated_dirs() -> Result<()> {
        let spool = tempfile::tempdir().map_err(failure)?;

        // Unrelated application `.tmp*` directory with NO Postberg ownership marker
        // MUST NEVER be deleted.
        let unrelated = spool.path().join(".tmpUNRELATED");
        std::fs::create_dir_all(&unrelated).map_err(failure)?;
        std::fs::write(unrelated.join("precious"), b"keep").map_err(failure)?;

        // Crashed legacy Postberg-marked `.tmp*` directory (unlocked `.postberg.lock`).
        let legacy_crashed = spool.path().join(".tmpLEGACY");
        std::fs::create_dir_all(&legacy_crashed).map_err(failure)?;
        std::fs::write(legacy_crashed.join(LEGACY_SPOOL_LOCK_FILE), b"").map_err(failure)?;
        std::fs::write(legacy_crashed.join("live"), b"stale").map_err(failure)?;

        // Crashed v1 Postberg-owned `.postberg-tmp-*` directory (unlocked magic marker).
        let v1_crashed = spool.path().join(".postberg-tmp-CRASHED");
        std::fs::create_dir_all(&v1_crashed).map_err(failure)?;
        std::fs::write(v1_crashed.join(SPOOL_LOCK_FILE), SPOOL_LOCK_MAGIC).map_err(failure)?;
        std::fs::write(v1_crashed.join("chunk"), b"data").map_err(failure)?;

        // Create an active locked tempdir in the same spool_dir.
        let active = LockedTempDir::new_in(spool.path())?;
        let active_path = active.path().to_path_buf();
        std::fs::write(active_path.join("live"), b"in-use").map_err(failure)?;

        let swept = sweep_stale_spool_dirs(spool.path())?;
        assert_eq!(
            swept, 2,
            "must remove both crashed Postberg-owned directories"
        );
        assert!(
            unrelated.exists(),
            "unrelated .tmp* directory without Postberg marker must be preserved"
        );
        assert!(!legacy_crashed.exists());
        assert!(!v1_crashed.exists());
        assert!(
            active_path.exists(),
            "actively locked staging directory must not be swept"
        );

        // Dropping the active LockedTempDir must remove it completely.
        drop(active);
        assert!(!active_path.exists());
        let leftover_staging: Vec<_> = std::fs::read_dir(spool.path())
            .map_err(failure)?
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with(SPOOL_TMP_PREFIX))
            .collect();
        assert!(
            leftover_staging.is_empty(),
            "spool_dir must have zero leftover Postberg staging dirs after drop, found {leftover_staging:?}"
        );
        Ok(())
    }

    #[test]
    fn repeated_hot_key_updates_do_not_double_count_tx_credits() -> Result<()> {
        let mut window = Window::default();
        window.begin(1, 10);
        let key = EncodedPk::default().i32(42);
        window.push(
            key.clone(),
            Mutation::Insert(vec![V::Text("a".repeat(1024))]),
        )?;
        let after_first = window.tx.bytes;
        let first_credits = window.tx.credits.bytes();
        for _ in 0..1_000 {
            window.push(
                key.clone(),
                Mutation::Update(vec![V::Text("b".repeat(1024))]),
            )?;
        }
        assert_eq!(
            window.tx.bytes, after_first,
            "updating the same hot key 1,000 times must not inflate tx.bytes"
        );
        assert_eq!(
            window.tx.credits.bytes(),
            first_credits,
            "updating the same hot key 1,000 times must not inflate tx.credits"
        );
        Ok(())
    }
}
