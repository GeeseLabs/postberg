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

//! Ordered backfill state owned by the commit sequencer. Inputs are complete
//! transactions. A failed attempt must be replayed from its starting cut.
use std::collections::BTreeMap;
use std::io::BufReader;
use std::io::BufWriter;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use exn::OptionExt;
use exn::bail;
use exn::ensure;
use postberg_pg::PgValue as V;
use serde::Deserialize;
use serde::Serialize;
use tempfile::NamedTempFile;
use uuid::Uuid;

use crate::EngineError;
use crate::Result;
use crate::error::failure;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Lsn(pub u64);
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct EncodedPkKey(pub Vec<u8>);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartialCoverageDescriptor {
    pub committed_pk: Option<EncodedPkKey>,
    pub committed_cut_lsn: Lsn,
    pub mandatory_future_scan_obligation: bool,
    pub reset_generation: u64,
    pub membership_epoch: u64,
    pub complete: bool,
}
impl PartialCoverageDescriptor {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.complete != self.mandatory_future_scan_obligation
                && (!self.complete || self.committed_pk.is_none()),
            EngineError::new("inconsistent prefix coverage")
        );
        Ok(())
    }
    pub fn should_suppress_on_replay(&self, pk: &EncodedPkKey, end_lsn: Lsn) -> bool {
        end_lsn <= self.committed_cut_lsn
            && (self.complete || Some(pk) <= self.committed_pk.as_ref())
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DurableCursor(pub PartialCoverageDescriptor);
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkingCursor(pub PartialCoverageDescriptor);
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedCut(pub PartialCoverageDescriptor);

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FullRow {
    pub values: Vec<V>,
    pub origins: Vec<Lsn>,
}
impl FullRow {
    pub fn new(values: Vec<V>, at: Lsn) -> Result<Self> {
        ensure!(
            !values.contains(&V::Unchanged),
            EngineError::new("unresolved TOAST")
        );
        Ok(Self {
            origins: vec![at; values.len()],
            values,
        })
    }
}
pub type Rows = BTreeMap<EncodedPkKey, FullRow>;
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Override {
    Present(FullRow),
    Absent,
}
type Entry = (EncodedPkKey, Override);

fn entries(file: &NamedTempFile) -> Result<impl Iterator<Item = Result<Entry>> + use<>> {
    Ok(
        serde_json::Deserializer::from_reader(BufReader::new(file.reopen().map_err(failure)?))
            .into_iter::<Entry>()
            .map(|v| v.map_err(failure)),
    )
}
fn write_entry(w: &mut impl Write, entry: &Entry) -> Result<()> {
    serde_json::to_writer(&mut *w, entry).map_err(failure)?;
    w.write_all(b"\n").map_err(failure)?;
    Ok(())
}

/// Sorted runs are ordered oldest to newest. Equal keys retain the newest
/// record even if it is a tombstone. Bound open files by merging at fan-in 8.
pub struct WindowOverride {
    dir: PathBuf,
    budget: usize,
    used: usize,
    pending: BTreeMap<EncodedPkKey, Override>,
    runs: Vec<NamedTempFile>,
}
impl WindowOverride {
    pub fn new(dir: &Path, budget: usize) -> Self {
        Self {
            dir: dir.into(),
            budget,
            used: 0,
            pending: BTreeMap::new(),
            runs: vec![],
        }
    }
    pub fn put(&mut self, pk: EncodedPkKey, value: Override) -> Result<()> {
        let size = pk.0.len()
            + std::mem::size_of::<Entry>()
            + match &value {
                Override::Absent => 0,
                Override::Present(row) => row
                    .values
                    .iter()
                    .map(|v| {
                        std::mem::size_of::<V>()
                            + 8
                            + match v {
                                V::Text(s) => s.len(),
                                V::Bytes(b) => b.len(),
                                _ => 0,
                            }
                    })
                    .sum::<usize>(),
            };
        self.used += size;
        self.pending.insert(pk, value);
        if self.used > self.budget {
            self.spill()?;
        }
        Ok(())
    }
    pub fn run_count(&self) -> usize {
        self.runs.len()
    }
    fn spill(&mut self) -> Result<()> {
        let file = NamedTempFile::new_in(&self.dir).map_err(failure)?;
        let mut w = BufWriter::new(file.as_file());
        for pair in std::mem::take(&mut self.pending) {
            write_entry(&mut w, &pair)?;
        }
        w.flush().map_err(failure)?;
        drop(w);
        self.used = 0;
        self.runs.push(file);
        if self.runs.len() >= 8 {
            let merged = NamedTempFile::new_in(&self.dir).map_err(failure)?;
            let mut out = BufWriter::new(merged.as_file());
            self.merge(|pair| write_entry(&mut out, &pair))?;
            out.flush().map_err(failure)?;
            drop(out);
            self.runs = vec![merged];
        }
        Ok(())
    }
    fn merge(&self, mut emit: impl FnMut(Entry) -> Result<()>) -> Result<()> {
        let mut streams = self.runs.iter().map(entries).collect::<Result<Vec<_>>>()?;
        let mut heads = streams
            .iter_mut()
            .map(|s| s.next().transpose())
            .collect::<Result<Vec<_>>>()?;
        while let Some(key) = heads.iter().flatten().map(|(k, _)| k).min().cloned() {
            let mut latest = None;
            for (head, stream) in heads.iter_mut().zip(&mut streams) {
                if head.as_ref().is_some_and(|(k, _)| *k == key) {
                    latest = head.take();
                    *head = stream.next().transpose()?;
                }
            }
            emit(latest.ok_or_raise(|| EngineError::new("missing merge head"))?)?;
        }
        Ok(())
    }
    fn get(&self, key: &EncodedPkKey) -> Result<Option<Override>> {
        if let Some(v) = self.pending.get(key) {
            return Ok(Some(v.clone()));
        }
        for file in self.runs.iter().rev() {
            for entry in entries(file)? {
                let (k, v) = entry?;
                if k == *key {
                    return Ok(Some(v));
                }
                if k > *key {
                    break;
                }
            }
        }
        Ok(None)
    }
    pub fn apply(self, rows: &mut Rows) -> Result<()> {
        self.merge(|(k, v)| {
            apply(rows, k, v);
            Ok(())
        })?;
        for (k, v) in self.pending {
            apply(rows, k, v);
        }
        Ok(())
    }
}
fn apply(rows: &mut Rows, k: EncodedPkKey, v: Override) {
    match v {
        Override::Present(row) => {
            rows.insert(k, row);
        }
        Override::Absent => {
            rows.remove(&k);
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Change {
    Insert(Vec<V>),
    Update {
        old_pk: EncodedPkKey,
        before: Option<Vec<V>>,
        after: Vec<V>,
    },
    Delete(EncodedPkKey),
    Truncate,
    SchemaBarrier {
        compatible: bool,
    },
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transaction {
    pub end_lsn: Lsn,
    pub changes: Vec<Change>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    PrefixOverlay,
    WindowOverride,
    DeferFutureScan,
}

/// Resolve before extracting the new key, including unchanged PK columns.
/// The caller supplies the same ordered PK codec used by the fenced scan.
///
/// Only resolves `V::Unchanged` TOAST columns when the resulting row actually
/// lands in the covered region (`new_route != DeferFutureScan`), so unrelated
/// updates on unscanned future rows skip cleanly without spurious TOAST errors,
/// while updates moving into or within the covered region never silently turn
/// unchanged TOAST into SQL `NULL`.
struct ResolvedOld {
    row: FullRow,
    from_sql: bool,
}

fn endpoints_routed(
    change: Change,
    at: Lsn,
    working: &WorkingCursor,
    open: Option<&WindowHigh>,
    lookup: impl FnOnce(&EncodedPkKey, bool) -> Result<Option<ResolvedOld>>,
    encode: &impl Fn(&[V]) -> Result<EncodedPkKey>,
) -> Result<Vec<(EncodedPkKey, Override, bool)>> {
    match change {
        Change::Insert(v) => {
            let row = FullRow::new(v, at)?;
            let k = encode(&row.values)?;
            if route(working, open, &k) == Route::DeferFutureScan {
                Ok(Vec::new())
            } else {
                Ok(vec![(k, Override::Present(row), false)])
            }
        }
        Change::Delete(k) => {
            if route(working, open, &k) == Route::DeferFutureScan {
                Ok(Vec::new())
            } else {
                Ok(vec![(k, Override::Absent, false)])
            }
        }
        Change::Update {
            old_pk,
            before,
            mut after,
        } => {
            let old_covered = route(working, open, &old_pk) != Route::DeferFutureScan;
            let mut out = Vec::with_capacity(2);
            if old_covered {
                out.push((old_pk.clone(), Override::Absent, false));
            }
            if !after.contains(&V::Unchanged) {
                let new_pk = encode(&after)?;
                if route(working, open, &new_pk) != Route::DeferFutureScan {
                    out.push((new_pk, Override::Present(FullRow::new(after, at)?), false));
                }
                return Ok(out);
            }
            // If `after` has no unchanged PK columns, we can route `new_pk` before
            // fetching TOAST; if `new_pk` is also deferred to a future chunk scan,
            // skip TOAST resolution cleanly.
            //
            // Cross-time causality: `sql` was captured at a snapshot `S >= low` that
            // may be strictly later than `at`. Reading `sql` is only safe when
            // `open.is_some()` (`at > low`) AND `new_pk == old_pk` (in-place update on
            // the same key). For `at <= low` or PK-changing updates (`old_pk != new_pk`),
            // `sql` could hold a future re-inserted row at `old_pk`, so we forbid `sql`
            // and require a causal source (`overrides`/`self.rows`/`committed`/`before`).
            let allow_sql = match encode(&after) {
                Ok(new_pk) => {
                    if route(working, open, &new_pk) == Route::DeferFutureScan {
                        return Ok(out);
                    }
                    open.is_some() && new_pk == old_pk
                }
                // A PK column itself is `V::Unchanged`: `new_pk` is unknown (a composite PK
                // may have mutated another PK column to migrate into the covered range), so
                // never assume `new_pk == old_pk` and never silently drop the update.
                Err(_) => false,
            };
            let mut origins = vec![at; after.len()];
            let (old, from_sql) = match lookup(&old_pk, allow_sql)? {
                Some(found) => (found.row, found.from_sql),
                None => match before {
                    Some(b) => (FullRow::new(b, at)?, false),
                    None => bail!(EngineError::new("unresolved TOAST requires FULL")),
                },
            };
            ensure!(
                old.values.len() == after.len()
                    && old.origins.len() == after.len()
                    && encode(&old.values)? == old_pk,
                EngineError::new("old row mismatch")
            );
            for (i, v) in after.iter_mut().enumerate() {
                if *v == V::Unchanged {
                    *v = old.values[i].clone();
                    origins[i] = old.origins[i];
                }
            }
            let new_pk = encode(&after)?;
            if route(working, open, &new_pk) != Route::DeferFutureScan {
                out.push((
                    new_pk,
                    Override::Present(FullRow {
                        values: after,
                        origins,
                    }),
                    from_sql,
                ));
            }
            Ok(out)
        }
        _ => bail!(EngineError::new("expected row change")),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttemptId {
    pub token: Uuid,
    pub binding: String,
    pub generation: u64,
    pub chunk: u64,
    pub start: WorkingCursor,
}
pub enum Signal {
    Low(Lsn),
    High(Lsn),
    Page { rows: Vec<Vec<V>>, eof: bool },
}

/// Register before LOW. Keep ordered WAL independent of SQL completion.
/// Consume only after HIGH has actually passed the decoder, never on SQL ack.
pub struct Attempt {
    pub id: AttemptId,
    low: Option<Lsn>,
    high: Option<Lsn>,
    page: Option<(Vec<Vec<V>>, bool)>,
    wal: NamedTempFile,
    overrides: WindowOverride,
    last: Lsn,
}
impl Attempt {
    pub fn register(
        binding: String,
        generation: u64,
        chunk: u64,
        start: WorkingCursor,
        dir: &Path,
        budget: usize,
    ) -> Result<Self> {
        ensure!(!start.0.complete, EngineError::new("scan already complete"));
        Ok(Self {
            last: start.0.committed_cut_lsn,
            id: AttemptId {
                token: Uuid::new_v4(),
                binding,
                generation,
                chunk,
                start,
            },
            low: None,
            high: None,
            page: None,
            wal: NamedTempFile::new_in(dir).map_err(failure)?,
            overrides: WindowOverride::new(dir, budget),
        })
    }
    pub fn signal(&mut self, id: &AttemptId, event: Signal) -> bool {
        if *id != self.id {
            return false;
        }
        match event {
            Signal::Low(l) if self.low.is_none() => self.low = Some(l),
            Signal::High(h) if self.high.is_none() => self.high = Some(h),
            Signal::Page { rows, eof } if self.page.is_none() => self.page = Some((rows, eof)),
            _ => return false,
        }
        true
    }
    pub fn ready(&self) -> bool {
        self.low.is_some() && self.high.is_some() && self.page.is_some()
    }
    pub fn hold(&mut self, tx: &Transaction) -> Result<()> {
        ensure!(
            tx.end_lsn > self.last,
            EngineError::new("out-of-order transaction")
        );
        let mut writer = BufWriter::new(self.wal.as_file_mut());
        serde_json::to_writer(&mut writer, tx).map_err(failure)?;
        writer.write_all(b"\n").map_err(failure)?;
        writer.flush().map_err(failure)?;
        self.last = tx.end_lsn;
        Ok(())
    }

    /// Hold a potentially large transaction by streaming its changes into bounded
    /// `Transaction` batches sharing the same `end_lsn`, keeping peak memory `O(batch)`
    /// during both staging and `install_delta` replay while preserving strict LSN ordering.
    pub fn hold_stream<E>(
        &mut self,
        end_lsn: Lsn,
        changes: impl IntoIterator<Item = std::result::Result<Change, E>>,
        mut map_err: impl FnMut(E) -> exn::Exn<EngineError>,
    ) -> Result<bool> {
        const MAX_CHANGES_PER_RECORD: usize = 256;
        ensure!(
            end_lsn > self.last,
            EngineError::new("out-of-order transaction")
        );
        let mut writer = BufWriter::new(self.wal.as_file_mut());
        let mut batch = Vec::with_capacity(MAX_CHANGES_PER_RECORD);
        let mut wrote_any = false;
        for item in changes {
            let change = item.map_err(&mut map_err)?;
            batch.push(change);
            if batch.len() >= MAX_CHANGES_PER_RECORD {
                let record = Transaction {
                    end_lsn,
                    changes: std::mem::take(&mut batch),
                };
                serde_json::to_writer(&mut writer, &record).map_err(failure)?;
                writer.write_all(b"\n").map_err(failure)?;
                wrote_any = true;
            }
        }
        if !batch.is_empty() {
            let record = Transaction {
                end_lsn,
                changes: batch,
            };
            serde_json::to_writer(&mut writer, &record).map_err(failure)?;
            writer.write_all(b"\n").map_err(failure)?;
            wrote_any = true;
        }
        if wrote_any {
            writer.flush().map_err(failure)?;
            self.last = end_lsn;
        }
        Ok(wrote_any)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WindowHigh {
    Finite(EncodedPkKey),
    PlusInfinity,
}

pub fn route(cursor: &WorkingCursor, high: Option<&WindowHigh>, pk: &EncodedPkKey) -> Route {
    if cursor.0.complete || Some(pk) <= cursor.0.committed_pk.as_ref() {
        Route::PrefixOverlay
    } else if matches!(high, Some(WindowHigh::PlusInfinity))
        || matches!(high,Some(WindowHigh::Finite(h)) if pk<=h)
    {
        Route::WindowOverride
    } else {
        Route::DeferFutureScan
    }
}

/// Reconciled prefix mutations produced by installing a fenced backfill window
/// or applying an inter-window WAL commit.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct InstalledDelta {
    /// True if a `TRUNCATE` cleared previously published prefix rows.
    pub cleared: bool,
    /// Rows to upsert (new chunk rows and WAL updates/inserts to covered prefix keys).
    pub upserts: Rows,
    /// Covered prefix keys deleted by WAL tombstones.
    pub deletes: Vec<EncodedPkKey>,
}

impl InstalledDelta {
    /// Merge a subsequent delta into `self`, preserving truncate ordering.
    pub fn merge(&mut self, other: Self) {
        if other.cleared {
            self.cleared = true;
            self.upserts.clear();
            self.deletes.clear();
        }
        for k in other.deletes {
            self.upserts.remove(&k);
            if !self.deletes.contains(&k) {
                self.deletes.push(k);
            }
        }
        for (k, v) in other.upserts {
            self.deletes.retain(|d| d != &k);
            self.upserts.insert(k, v);
        }
    }
}

/// Staged prefix. The durable rows themselves live in the caller's committed
/// generation. Recovery loads only that snapshot, never an attempt spool.
pub struct Backfill {
    pub durable: DurableCursor,
    pub working: WorkingCursor,
    pub rows: Rows,
}
impl Backfill {
    pub fn recover(durable: DurableCursor, rows: Rows) -> Result<Self> {
        durable.0.validate()?;
        ensure!(
            rows.last_key_value().is_none_or(
                |(k, _)| durable.0.complete || Some(k) <= durable.0.committed_pk.as_ref()
            ),
            EngineError::new("row outside coverage")
        );
        Ok(Self {
            working: WorkingCursor(durable.0.clone()),
            durable,
            rows,
        })
    }
    /// The callback must persist rows and coverage in the same successful root CAS.
    pub fn publish(&mut self, cas: impl FnOnce(&PublishedCut, &Rows) -> Result<()>) -> Result<()> {
        let cut = PublishedCut(self.working.0.clone());
        cas(&cut, &self.rows)?;
        self.durable = DurableCursor(cut.0);
        Ok(())
    }

    /// Between windows, including after HIGH. Stage each transaction before
    /// exposing any endpoint. Future rows are supplied by the next fenced scan.
    pub fn commit(
        &mut self,
        tx: Transaction,
        encode: &impl Fn(&[V]) -> Result<EncodedPkKey>,
    ) -> Result<()> {
        let _ = self.commit_delta(tx, encode)?;
        Ok(())
    }

    /// Variant of [`Backfill::commit`] returning the exact prefix delta applied
    /// so streaming publishers can materialize updates and tombstones atomically.
    pub fn commit_delta(
        &mut self,
        tx: Transaction,
        encode: &impl Fn(&[V]) -> Result<EncodedPkKey>,
    ) -> Result<InstalledDelta> {
        let at = tx.end_lsn;
        if at <= self.durable.0.committed_cut_lsn {
            // Covered endpoints are suppressed before TOAST. All remaining
            // endpoints belong to the mandatory future scan at this cut.
            return Ok(InstalledDelta::default());
        }
        ensure!(
            at > self.working.0.committed_cut_lsn,
            EngineError::new("out-of-order transaction")
        );
        let mut delta = BTreeMap::new();
        let mut cleared = false;
        for change in tx.changes {
            match change {
                Change::Truncate => {
                    delta.clear();
                    cleared = true;
                }
                Change::SchemaBarrier { compatible } => {
                    ensure!(compatible, EngineError::new("incompatible DDL"))
                }
                other => {
                    let lookup = |k: &EncodedPkKey, _allow_sql: bool| {
                        Ok(match delta.get(k) {
                            Some(Override::Present(row)) => Some(ResolvedOld {
                                row: row.clone(),
                                from_sql: false,
                            }),
                            Some(Override::Absent) => None,
                            None if !cleared => self.rows.get(k).cloned().map(|row| ResolvedOld {
                                row,
                                from_sql: false,
                            }),
                            None => None,
                        })
                    };
                    for (k, v, _) in
                        endpoints_routed(other, at, &self.working, None, lookup, encode)?
                    {
                        delta.insert(k, v);
                    }
                }
            }
        }
        let mut out = InstalledDelta {
            cleared,
            upserts: BTreeMap::new(),
            deletes: Vec::new(),
        };
        if cleared {
            self.rows.clear();
        }
        for (k, v) in delta {
            match &v {
                Override::Present(row) => {
                    out.upserts.insert(k.clone(), row.clone());
                }
                Override::Absent => {
                    out.deletes.push(k.clone());
                }
            }
            apply(&mut self.rows, k, v);
        }
        self.working.0.committed_cut_lsn = at;
        Ok(out)
    }

    pub fn install(
        &mut self,
        attempt: Attempt,
        encode: &impl Fn(&[V]) -> Result<EncodedPkKey>,
    ) -> Result<()> {
        let _ = self.install_delta(attempt, encode)?;
        Ok(())
    }

    /// Reconcile a completed fenced chunk attempt with its held WAL window and
    /// return the exact delta (chunk rows, prefix updates, and prefix tombstones)
    /// to publish atomically into Iceberg.
    pub fn install_delta(
        &mut self,
        attempt: Attempt,
        encode: &impl Fn(&[V]) -> Result<EncodedPkKey>,
    ) -> Result<InstalledDelta> {
        self.install_delta_with_resolver(attempt, encode, &mut |_| Ok(None))
    }

    pub fn install_delta_with_resolver(
        &mut self,
        attempt: Attempt,
        encode: &impl Fn(&[V]) -> Result<EncodedPkKey>,
        resolve_committed: &mut impl FnMut(&EncodedPkKey) -> Result<Option<Vec<V>>>,
    ) -> Result<InstalledDelta> {
        let Attempt {
            id,
            low,
            high,
            page,
            wal,
            mut overrides,
            ..
        } = attempt;
        ensure!(id.start == self.working, EngineError::new("stale cursor"));
        let low = low.ok_or_raise(|| EngineError::new("missing LOW"))?;
        let high = high.ok_or_raise(|| EngineError::new("missing HIGH"))?;
        ensure!(
            self.working.0.committed_cut_lsn <= low && low < high,
            EngineError::new("invalid window")
        );
        let (page, eof) = page.ok_or_raise(|| EngineError::new("missing SQL page"))?;
        let mut sql = Rows::new();
        for values in page {
            let row = FullRow::new(values, low)?;
            let key = encode(&row.values)?;
            ensure!(
                Some(&key) > self.working.0.committed_pk.as_ref()
                    && sql.last_key_value().is_none_or(|(prev, _)| prev < &key),
                EngineError::new("duplicate or unordered SQL key")
            );
            sql.insert(key, row);
        }
        let upper = if eof {
            WindowHigh::PlusInfinity
        } else {
            WindowHigh::Finite(
                sql.last_key_value()
                    .ok_or_raise(|| EngineError::new("empty nonfinal page"))?
                    .0
                    .clone(),
            )
        };
        let mut cleared = false;
        let mut sql_borrowed = std::collections::BTreeSet::<EncodedPkKey>::new();
        let records =
            serde_json::Deserializer::from_reader(BufReader::new(wal.reopen().map_err(failure)?))
                .into_iter::<Transaction>();
        for tx in records {
            let tx = tx.map_err(failure)?;
            let at = tx.end_lsn;
            ensure!(
                at <= high,
                EngineError::new("post-HIGH transaction must follow installation")
            );
            let open = (at > low).then_some(&upper);
            for change in tx.changes {
                match change {
                    Change::Truncate => {
                        cleared = true;
                        if open.is_some() {
                            sql.clear();
                        }
                        overrides.pending.clear();
                        overrides.runs.clear();
                        overrides.used = 0;
                        sql_borrowed.clear();
                    }
                    Change::SchemaBarrier { compatible } => {
                        ensure!(compatible, EngineError::new("incompatible DDL"))
                    }
                    other => {
                        let committed_lsn = self.working.0.committed_cut_lsn;
                        let lookup = |k: &EncodedPkKey, allow_sql: bool| {
                            Ok(match overrides.get(k)? {
                                Some(Override::Present(row)) => {
                                    let borrowed = sql_borrowed.contains(k);
                                    if borrowed && !allow_sql {
                                        None
                                    } else {
                                        Some(ResolvedOld {
                                            row,
                                            from_sql: borrowed,
                                        })
                                    }
                                }
                                Some(Override::Absent) => None,
                                None => {
                                    if allow_sql && let Some(row) = sql.get(k) {
                                        Some(ResolvedOld {
                                            row: row.clone(),
                                            from_sql: true,
                                        })
                                    } else if !cleared {
                                        if let Some(row) = self.rows.get(k) {
                                            Some(ResolvedOld {
                                                row: row.clone(),
                                                from_sql: false,
                                            })
                                        } else if let Some(vals) = resolve_committed(k)? {
                                            Some(ResolvedOld {
                                                row: FullRow::new(vals, committed_lsn)?,
                                                from_sql: false,
                                            })
                                        } else {
                                            None
                                        }
                                    } else {
                                        None
                                    }
                                }
                            })
                        };
                        for (key, value, borrowed_sql) in
                            endpoints_routed(other, at, &self.working, open, lookup, encode)?
                        {
                            if borrowed_sql {
                                sql_borrowed.insert(key.clone());
                            } else {
                                sql_borrowed.remove(&key);
                            }
                            overrides.put(key, value)?;
                        }
                    }
                }
            }
        }
        // Finish all fallible reads before mutating the staged prefix. Runs are
        // merged oldest-to-newest followed by `pending` (newest), so a newer
        // `Present` override clears any older spilled `Absent` tombstone for the
        // same key, keeping spilled and in-memory execution identical.
        let mut removed = std::collections::BTreeSet::new();
        let mut merge = |(key, value): Entry| {
            match &value {
                Override::Absent => {
                    if route(&self.working, None, &key) == Route::PrefixOverlay {
                        removed.insert(key.clone());
                    }
                }
                Override::Present(_) => {
                    removed.remove(&key);
                }
            }
            apply(&mut sql, key, value);
            Ok(())
        };
        overrides.merge(&mut merge)?;
        for entry in overrides.pending {
            merge(entry)?;
        }
        let deletes: Vec<EncodedPkKey> = removed.iter().cloned().collect();
        let mut delta = InstalledDelta {
            cleared,
            upserts: sql.clone(),
            deletes,
        };
        if cleared {
            self.rows.clear();
        }
        for key in &removed {
            self.rows.remove(key);
            delta.upserts.remove(key);
        }
        self.rows.append(&mut sql);
        let coverage = &mut self.working.0;
        coverage.committed_cut_lsn = high;
        coverage.complete = eof;
        coverage.mandatory_future_scan_obligation = !eof;
        coverage.committed_pk = match upper {
            WindowHigh::Finite(k) => Some(k),
            WindowHigh::PlusInfinity => None,
        };
        Ok(delta)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackfillEscalation {
    BootstrapSlotHandoff,
    FullRebootstrap,
    DiagnosedStop,
}
pub struct BackfillBounds {
    pub window_timeout: Duration,
    pub max_stall: Duration,
    pub max_retries: u32,
    pub fallback: BackfillEscalation,
}
impl BackfillBounds {
    /// Cancel this attempt on timeout. Escalate after the retry or durable
    /// progress bound, even when successive working cuts still advance.
    pub fn check(
        &self,
        elapsed: Duration,
        stalled: Duration,
        failures: u32,
    ) -> Result<Option<BackfillEscalation>> {
        if stalled >= self.max_stall || failures > self.max_retries {
            return Ok(Some(self.fallback));
        }
        ensure!(
            elapsed < self.window_timeout,
            EngineError::new("backfill deadline exceeded")
        );
        Ok(None)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stream {
    Boot,
    Main,
}

/// The main sequencer must retain this complete ordered list of C obligations
/// and its WAL until the root installs the applied generation. Other tables
/// stay on Main throughout. On pre-CAS disk loss reconstruct from snapshot
/// and list, or start a new bootstrap if either was lost.
pub struct BootstrapHandoffCoordinator {
    staging: Backfill,
    interval: std::collections::VecDeque<(Lsn, Stream)>,
    sync: Lsn,
    installed: bool,
}
impl BootstrapHandoffCoordinator {
    pub fn copied(
        snapshot: Rows,
        boot: Lsn,
        sync: Lsn,
        interval: Vec<(Lsn, Stream)>,
    ) -> Result<Self> {
        ensure!(boot <= sync, EngineError::new("invalid bootstrap interval"));
        let mut last = boot;
        for (end, _) in &interval {
            ensure!(
                *end > last && *end <= sync,
                EngineError::new("duplicate or unordered bootstrap obligation")
            );
            last = *end;
        }
        let coverage = PartialCoverageDescriptor {
            committed_pk: None,
            committed_cut_lsn: boot,
            complete: true,
            mandatory_future_scan_obligation: false,
            reset_generation: 0,
            membership_epoch: 0,
        };
        Ok(Self {
            staging: Backfill::recover(DurableCursor(coverage), snapshot)?,
            interval: interval.into(),
            sync,
            installed: false,
        })
    }
    pub fn apply(
        &mut self,
        source: Stream,
        tx: Transaction,
        encode: &impl Fn(&[V]) -> Result<EncodedPkKey>,
    ) -> Result<()> {
        ensure!(
            self.interval.front() == Some(&(tx.end_lsn, source)),
            EngineError::new("wrong bootstrap stream or transaction order")
        );
        self.staging.commit(tx, encode)?;
        self.interval.pop_front();
        Ok(())
    }
    pub fn handoff(&mut self, cas: impl FnOnce(Lsn, &Rows) -> Result<()>) -> Result<()> {
        ensure!(
            !self.installed && self.interval.is_empty(),
            EngineError::new("bootstrap handoff not ready")
        );
        cas(self.sync, &self.staging.rows)?;
        self.installed = true;
        Ok(())
    }
    /// The sequencer supplies a root read bound to this binding and generation.
    /// A missing receipt leaves the protected WAL and snapshot required.
    pub fn recover_installed(
        sync: Lsn,
        read_root: impl FnOnce() -> Result<Option<(Lsn, Rows)>>,
    ) -> Result<Self> {
        let (cut, rows) = read_root()?.ok_or_raise(|| {
            EngineError::new("handoff not committed: rebuild from retained interval")
        })?;
        ensure!(cut == sync, EngineError::new("handoff receipt mismatch"));
        let mut recovered = Self::copied(rows, sync, sync, vec![])?;
        recovered.installed = true;
        Ok(recovered)
    }
    pub fn main_after_handoff(self) -> Result<Backfill> {
        ensure!(
            self.installed,
            EngineError::new("bootstrap still owns interval")
        );
        let mut state = self.staging;
        state.working.0.committed_cut_lsn = self.sync;
        state.durable = DurableCursor(state.working.0.clone());
        Ok(state)
    }
    /// After a crash, use only the authoritative root's handoff receipt for
    /// this generation. A local successful copy or catch-up is insufficient.
    pub fn drop_boot(&self, drop_slot: impl FnOnce() -> Result<()>) -> Result<()> {
        ensure!(
            self.installed,
            EngineError::new("bootstrap slot still required")
        );
        drop_slot()
    }
}
