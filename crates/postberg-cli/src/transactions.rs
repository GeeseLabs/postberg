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

//! pgoutput can interleave segments of multiple uncommitted transactions with
//! normal commits. Spool the raw segments and decode only committed changes.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fs::File;
use std::io::BufReader;
use std::io::BufWriter;
use std::io::Read;
use std::io::Seek;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

use exn::OptionExt;
use exn::ensure;
use postberg_engine::Credits;
use postberg_engine::admission::SpoolQuota;
use postberg_pg::Event;
use postberg_pg::decode;

use crate::error::CliError;
use crate::error::Result;
use crate::error::failure;
use crate::error::from_exn;
pub fn default_threshold() -> usize {
    postberg_engine::memory_budget().tx_spool_threshold
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
enum FrameKind {
    Regular = 0,
    Streamed = 1,
}

struct Spool {
    kind: FrameKind,
    generation: u64,
    xid: u32,
    rel_epoch: u64,
    ram: Vec<u8>,
    ram_credits: postberg_engine::Credits,
    file: Option<BufWriter<File>>,
    aborted: BTreeSet<u32>,
    truncates: BTreeMap<u32, BTreeSet<u32>>,
    relations: BTreeMap<u32, BTreeSet<u32>>,
    index_bytes: BTreeMap<u32, usize>,
    count: u64,
    max_len: usize,
    bookkeeping: usize,
    bookkeeping_credits: Option<postberg_engine::Credits>,
}
impl Spool {
    fn new(kind: FrameKind, xid: u32, generation: u64) -> Self {
        Self {
            kind,
            xid,
            generation,
            rel_epoch: 0,
            ram: vec![],
            ram_credits: Default::default(),
            file: None,
            aborted: BTreeSet::new(),
            truncates: BTreeMap::new(),
            relations: BTreeMap::new(),
            index_bytes: BTreeMap::new(),
            count: 0,
            max_len: 0,
            bookkeeping: 0,
            bookkeeping_credits: None,
        }
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "transaction staging helper passes explicit row payload, budget, and spill context"
    )]
    fn push(
        &mut self,
        dir: &Path,
        threshold: usize,
        payload: &[u8],
        frame: postberg_pg::Frame,
        changes: &impl CommittedChanges,
        quota: Option<&mut SpoolQuota>,
        wal_headroom: Option<u64>,
    ) -> Result<()> {
        let subxid = frame.xid.unwrap_or(self.xid);
        // Bound by routed tables, not keys or subtransactions. Repeated
        // mutations and aborted subtransactions can only overestimate.
        let mut count = |oid, tuple: &postberg_pg::Tuple| {
            if let Some(bytes) = changes.index_bytes(oid, tuple) {
                let total = self.index_bytes.entry(oid).or_default();
                *total = total.saturating_add(bytes);
            }
        };
        match frame.event {
            Event::Insert { rel, new } => count(rel, &new),
            Event::Delete { rel, old, .. } => count(rel, &old),
            Event::Update { rel, old, new, .. } => {
                if let Some(old) = old {
                    count(rel, &old);
                }
                count(rel, &new);
            }
            Event::Relation(ref rel) => {
                self.rel_epoch += 1;
                self.relations.entry(subxid).or_default().insert(rel.id);
            }
            Event::Truncate { relations, .. } => {
                if self.bookkeeping_credits.is_none() {
                    self.bookkeeping_credits =
                        Some(postberg_engine::Credits::reserve(1 << 20).map_err(from_exn)?);
                }
                self.bookkeeping += relations.len() + 1;
                ensure!(
                    self.bookkeeping <= 4096,
                    CliError::new("truncate bookkeeping capacity exceeded")
                );
                self.truncates.entry(subxid).or_default().extend(relations)
            }
            Event::StreamStart { .. }
            | Event::StreamStop
            | Event::StreamCommit { .. }
            | Event::StreamAbort { .. }
            | Event::Begin { .. }
            | Event::Commit { .. } => exn::bail!(CliError::new("nested transaction frame")),
            _ => {}
        }
        let len = u32::try_from(payload.len()).map_err(failure)?;
        let record_bytes = 29usize.saturating_add(payload.len());
        if self.file.is_none() && self.ram.len() + record_bytes >= threshold {
            let spill_bytes = self.ram.len().saturating_add(record_bytes) as u64;
            if let Some(quota) = quota {
                quota
                    .reserve(self.xid, spill_bytes, 1, wal_headroom)
                    .map_err(from_exn)?;
            }
            let mut writer = BufWriter::new(tempfile::tempfile_in(dir).map_err(failure)?);
            writer.write_all(&self.ram).map_err(failure)?;
            self.ram = Vec::new();
            self.ram_credits = Default::default();
            self.file = Some(writer);
        } else if self.file.is_some()
            && let Some(quota) = quota
        {
            quota
                .reserve(self.xid, record_bytes as u64, 0, wal_headroom)
                .map_err(from_exn)?;
        }
        let required = self.ram.len() + 29 + payload.len();
        if self.file.is_none() && required > self.ram.capacity() {
            let capacity = required.next_power_of_two().min(threshold);
            self.ram_credits = postberg_engine::Credits::reserve(capacity).map_err(from_exn)?;
            self.ram.reserve_exact(capacity - self.ram.len());
        }
        let out: &mut dyn Write = match &mut self.file {
            Some(f) => f,
            None => &mut self.ram,
        };
        out.write_all(&[self.kind as u8]).map_err(failure)?;
        out.write_all(&self.generation.to_be_bytes())
            .map_err(failure)?;
        out.write_all(&self.xid.to_be_bytes()).map_err(failure)?;
        out.write_all(&subxid.to_be_bytes()).map_err(failure)?;
        out.write_all(&self.rel_epoch.to_be_bytes())
            .map_err(failure)?;
        out.write_all(&len.to_be_bytes()).map_err(failure)?;
        out.write_all(payload).map_err(failure)?;
        self.max_len = self.max_len.max(payload.len());
        self.count += 1;
        Ok(())
    }
    fn replay(mut self, end: u64, durable: u64, changes: &mut impl CommittedChanges) -> Result<()> {
        if end > durable {
            let truncates = self
                .truncates
                .into_iter()
                .filter(|(sub, _)| !self.aborted.contains(sub))
                .flat_map(|(_, ids)| ids)
                .collect();
            let relations = self
                .relations
                .into_iter()
                .filter(|(sub, _)| !self.aborted.contains(sub))
                .flat_map(|(_, ids)| ids)
                .collect();
            changes.begin(end, truncates, relations, self.index_bytes)?;
        }
        let mut input: Box<dyn Read> = if let Some(mut f) = self.file.take() {
            f.rewind().map_err(failure)?;
            Box::new(BufReader::new(f.into_inner().map_err(failure)?))
        } else {
            Box::new(std::io::Cursor::new(self.ram))
        };
        let mut epoch = 0;
        for _ in 0..self.count {
            let mut header = [0; 29];
            input.read_exact(&mut header).map_err(failure)?;
            let streamed = match header[0] {
                0 => false,
                1 => true,
                _ => exn::bail!(CliError::new("invalid frame kind")),
            };
            ensure!(
                header[0] == self.kind as u8
                    && header[1..9] == self.generation.to_be_bytes()
                    && header[9..13] == self.xid.to_be_bytes(),
                CliError::new("spool identity mismatch")
            );
            let sub = u32::from_be_bytes(header[13..17].try_into().map_err(failure)?);
            let len = u32::from_be_bytes(header[25..].try_into().map_err(failure)?) as usize;
            ensure!(len <= self.max_len, CliError::new("invalid spool length"));
            // Admit only this frame. A later reservation may join a worker,
            // so neither the allocation nor its replay lease can cross frames.
            let mut credits = changes.reserve_replay(6 * len)?;
            let mut buf = vec![0; len];
            input.read_exact(&mut buf).map_err(failure)?;
            let frame = decode(&buf, streamed).map_err(from_exn)?;
            drop(buf);
            if matches!(frame.event, Event::Relation(_)) {
                epoch += 1u64;
            }
            ensure!(
                frame.xid.unwrap_or(self.xid) == sub && header[17..25] == epoch.to_be_bytes(),
                CliError::new("spool frame mismatch")
            );
            if !self.aborted.contains(&sub)
                && (end > durable || matches!(frame.event, Event::Relation(_)))
            {
                changes.apply(end, self.xid, frame.event, &mut credits)?;
            }
        }
        drop(input);
        if end > durable {
            // Keep worker admission guarded while folding the mutable window.
            let _seal = changes.reserve_replay(0)?;
            changes.seal(end)?;
        }
        Ok(())
    }
}
pub trait CommittedChanges {
    fn seal(&mut self, _end: u64) -> Result<()> {
        Ok(())
    }
    fn reserve_replay(&mut self, scratch: usize) -> Result<Credits> {
        Credits::replay(scratch, 0, true)
            .map_err(from_exn)?
            .ok_or_raise(|| CliError::new("missing replay reservation"))
    }
    fn index_bytes(&self, _oid: u32, _tuple: &postberg_pg::Tuple) -> Option<usize> {
        None
    }
    fn begin(
        &mut self,
        _end: u64,
        _truncates: BTreeSet<u32>,
        _relations: BTreeSet<u32>,
        _index_bytes: BTreeMap<u32, usize>,
    ) -> Result<()> {
        Ok(())
    }
    fn apply(&mut self, end: u64, tx_xid: u32, event: Event, credits: &mut Credits) -> Result<()>;
    fn poison(&mut self) {}
}
impl<F: FnMut(Event) -> Result<()>> CommittedChanges for F {
    fn apply(&mut self, _: u64, _: u32, event: Event, _: &mut Credits) -> Result<()> {
        self(event)
    }
}
pub struct Transactions {
    dir: PathBuf,
    threshold: usize,
    quota: Option<SpoolQuota>,
    wal_headroom: Option<u64>,
    streams: BTreeMap<u32, Spool>,
    active: Option<u32>,
    regular: Spool,
    generation: u64,
    poisoned: bool,
    pub idle: Option<(u64, Vec<u8>)>,
    watermarks: Vec<(u64, postberg_pg::WatermarkMarker)>,
    // Transaction frames can delay delivery of an outstanding marker.
    // Unrelated nontransactional messages must not feed the watchdog.
    pub tx_frame_progress: bool,
}
#[cfg(test)]
impl Default for Transactions {
    fn default() -> Self {
        Self::new(PathBuf::from("."), default_threshold())
    }
}
impl Transactions {
    pub fn new(dir: PathBuf, threshold: usize) -> Self {
        Self {
            dir,
            threshold: threshold.max(1),
            quota: None,
            wal_headroom: None,
            streams: BTreeMap::new(),
            active: None,
            regular: Spool::new(FrameKind::Regular, 0, 0),
            generation: 0,
            poisoned: false,
            idle: None,
            watermarks: Vec::new(),
            tx_frame_progress: false,
        }
    }
    pub fn with_quota(dir: PathBuf, threshold: usize, quota: SpoolQuota) -> Self {
        let mut tx = Self::new(dir, threshold);
        tx.quota = Some(quota);
        tx
    }
    #[expect(
        dead_code,
        reason = "watermark drain helper used by online backfill tests and upcoming streaming cutover"
    )]
    pub fn take_watermark_markers(&mut self) -> Vec<(u64, postberg_pg::WatermarkMarker)> {
        std::mem::take(&mut self.watermarks)
    }
    pub fn set_wal_headroom(&mut self, headroom: Option<u64>) {
        self.wal_headroom = headroom;
    }
    pub fn quota(&self) -> Option<&SpoolQuota> {
        self.quota.as_ref()
    }
    fn release_all_quotas(&mut self) {
        if let Some(quota) = &mut self.quota {
            if self.regular.xid != 0 {
                quota.finish(self.regular.xid);
            }
            for &xid in self.streams.keys() {
                quota.finish(xid);
            }
        }
    }
    pub fn accept(
        &mut self,
        payload: &[u8],
        durable: u64,
        mut changes: impl CommittedChanges,
    ) -> Result<Option<u64>> {
        ensure!(!self.poisoned, CliError::new("poisoned replay state"));
        let scratch = payload.len() * 3;
        let frame = changes.reserve_replay(scratch)?;
        self.tx_frame_progress = true;
        let result = self.process(payload, durable, &mut changes, frame);
        if result.is_err() {
            self.poisoned = true;
            self.release_all_quotas();
            self.streams.clear();
            self.regular = Spool::new(FrameKind::Regular, 0, 0);
            self.active = None;
            changes.poison();
        }
        result
    }
    fn process(
        &mut self,
        payload: &[u8],
        durable: u64,
        changes: &mut impl CommittedChanges,
        frame_credits: Credits,
    ) -> Result<Option<u64>> {
        if let Some(xid) = self.active {
            if payload == b"E" {
                self.active = None;
            } else {
                self.streams
                    .get_mut(&xid)
                    .ok_or_raise(|| CliError::new("missing stream"))?
                    .push(
                        &self.dir,
                        self.threshold,
                        payload,
                        decode(payload, true).map_err(from_exn)?,
                        changes,
                        self.quota.as_mut(),
                        self.wal_headroom,
                    )?;
            }
            return Ok(None);
        }
        let frame = decode(payload, false).map_err(from_exn)?;
        let (spool, end) = match frame.event {
            Event::StreamStart { xid, first } => {
                if first {
                    ensure!(
                        self.streams.len() < 256,
                        CliError::new("too many concurrent streamed transactions")
                    );
                    if let Some(quota) = &mut self.quota {
                        quota
                            .reserve(xid, 0, 1, self.wal_headroom)
                            .map_err(from_exn)?;
                    }
                    self.generation += 1;
                    let mut stream = Spool::new(FrameKind::Streamed, xid, self.generation);
                    stream.bookkeeping_credits =
                        Some(postberg_engine::Credits::reserve(1 << 20).map_err(from_exn)?);
                    stream.file = Some(BufWriter::with_capacity(
                        0,
                        tempfile::tempfile_in(&self.dir).map_err(failure)?,
                    ));
                    ensure!(
                        self.streams.insert(xid, stream).is_none(),
                        CliError::new("duplicate stream")
                    );
                }
                ensure!(
                    self.streams.contains_key(&xid),
                    CliError::new("unknown stream")
                );
                self.active = Some(xid);
                return Ok(None);
            }
            Event::StreamAbort { xid, subxid } => {
                if xid == subxid {
                    self.streams
                        .remove(&xid)
                        .ok_or_raise(|| CliError::new("unknown abort"))?;
                    if let Some(quota) = &mut self.quota {
                        quota.finish(xid);
                    }
                } else {
                    ensure!(
                        self.streams
                            .get(&xid)
                            .is_some_and(|s| s.aborted.len() < 4096),
                        CliError::new("abort bookkeeping capacity exceeded")
                    );
                    self.streams
                        .get_mut(&xid)
                        .ok_or_raise(|| CliError::new("unknown abort"))?
                        .aborted
                        .insert(subxid);
                }
                return Ok(None);
            }
            Event::StreamCommit { xid, end, .. } => (
                self.streams
                    .remove(&xid)
                    .ok_or_raise(|| CliError::new("unknown commit"))?,
                end,
            ),
            Event::Begin { xid, .. } => {
                ensure!(
                    xid != 0 && self.regular.count == 0 && self.regular.xid == 0,
                    CliError::new("nested begin")
                );
                self.regular = Spool::new(FrameKind::Regular, xid, 0);
                return Ok(None);
            }
            Event::Commit { end, .. } => {
                ensure!(self.regular.xid != 0, CliError::new("commit without Begin"));
                (
                    std::mem::replace(&mut self.regular, Spool::new(FrameKind::Regular, 0, 0)),
                    end,
                )
            }
            Event::Message {
                transactional: false,
                lsn,
                prefix,
                data,
            } => {
                self.tx_frame_progress = false;
                if prefix == "postberg.idle" && self.idle.as_ref() == Some(&(lsn, data.clone())) {
                    ensure!(
                        self.regular.xid == 0,
                        CliError::new("idle marker inside transaction")
                    );
                    self.idle = None;
                    return Ok(Some(lsn));
                }
                if prefix == postberg_pg::WATERMARK_PREFIX {
                    let marker = postberg_pg::WatermarkMarker::decode(&data).map_err(from_exn)?;
                    self.watermarks.push((lsn, marker));
                }
                return Ok(None);
            }
            _ => {
                ensure!(
                    self.regular.xid != 0,
                    CliError::new("regular frame without Begin")
                );
                self.regular.push(
                    &self.dir,
                    self.threshold,
                    payload,
                    frame,
                    changes,
                    self.quota.as_mut(),
                    self.wal_headroom,
                )?;
                return Ok(None);
            }
        };
        let committed_xid = spool.xid;
        // begin() may join an earlier publication. It must never inherit
        // the commit frame's lease while that publication waits for room.
        drop(frame_credits);
        let replay_res = spool.replay(end, durable, changes);
        if let Some(quota) = &mut self.quota {
            quota.finish(committed_xid);
        }
        replay_res?;
        Ok(Some(end))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn interleaved_stream_abort_and_replay() -> Result<()> {
        let dir = tempfile::tempdir().map_err(failure)?;
        let mut t = Transactions::new(dir.path().into(), 1);
        let mut seen = vec![];
        let mut accept = |wire: &[u8]| {
            t.accept(wire, 10, |evt| {
                if let Event::Truncate { relations, .. } = evt {
                    seen.extend(relations)
                }
                Ok(())
            })
        };
        for wire in [
            &b"S\0\0\0\x01\x01"[..],
            b"T\0\0\0\x02\0\0\0\x01\0\0\0\0\x05",
            b"E",
            b"S\0\0\0\x03\x01",
            b"E",
            b"A\0\0\0\x03\0\0\0\x03",
            b"A\0\0\0\x01\0\0\0\x02",
            b"S\0\0\0\x01\0",
            b"T\0\0\0\x01\0\0\0\x01\0\0\0\0\x06",
            b"E",
        ] {
            assert_eq!(accept(wire)?, None)
        }
        let mut commit = vec![0; 30];
        commit[0] = b'c';
        commit[4] = 1;
        commit[21] = 11;
        assert_eq!(accept(&commit)?, Some(11));
        assert_eq!(seen, [6]);
        Ok(())
    }
}

#[test]
fn regular_spill_preserves_decoder_order_and_poisons_partial_replay() -> Result<()> {
    let dir = tempfile::tempdir().map_err(failure)?;
    let mut tx = Transactions::new(dir.path().into(), 60);
    let insert = b"I\0\0\0\x01N\0\x01t\0\0\0\x011";
    let delete = b"D\0\0\0\x01K\0\x01t\0\0\0\x011";
    let mut commit = [0; 26];
    commit[0] = b'C';
    commit[17] = 42;
    for fail in [false, true] {
        tx.accept(&begin(), 0, |_| Ok(()))?;
        tx.accept(insert, 0, |_| Ok(()))?;
        assert!(tx.regular.file.is_none());
        tx.accept(delete, 0, |_| Ok(()))?;
        assert!(tx.regular.file.is_some());
        let mut order = vec![];
        let result = tx.accept(&commit, 0, |evt| {
            order.push(matches!(evt, Event::Insert { .. }));
            ensure!(!fail || order.len() < 2, CliError::new("consumer failed"));
            Ok(())
        });
        assert_eq!(order, [true, false]);
        assert_eq!(result.is_err(), fail);
        assert_eq!(tx.poisoned, fail);
    }
    assert!(tx.accept(insert, 0, |_| Ok(())).is_err());
    Ok(())
}

#[cfg(test)]
pub fn begin() -> [u8; 21] {
    let mut b = [0; 21];
    b[0] = b'B';
    b[20] = 1;
    b
}
#[test]
fn disk_from_stream_start_and_strict_regular_frames() -> Result<()> {
    let dir = tempfile::tempdir().map_err(failure)?;
    let mut tx = Transactions::new(dir.path().into(), usize::MAX);
    for id in 1u8..=128 {
        tx.accept(&[b'S', 0, 0, 0, id, 1], 0, |_| Ok(()))?;
        tx.accept(&[b'I', 0, 0, 0, id, 0, 0, 0, 1, b'N', 0, 0], 0, |_| Ok(()))?;
        tx.accept(b"E", 0, |_| Ok(()))?;
    }
    assert!(
        tx.streams
            .values()
            .all(|s| s.ram.capacity() == 0 && s.file.as_ref().unwrap().capacity() == 0)
    );
    let mut commit = [0; 26];
    commit[0] = b'C';
    for frame in [&commit[..], &[b'I', 0, 0, 0, 1, b'N', 0, 0]] {
        assert!(
            Transactions::default()
                .accept(frame, 0, |_| Ok(()))
                .is_err()
        );
    }
    Ok(())
}
