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

//! Scratch runs have a length-prefixed binary key and payload. Only
//! keys enter the heap. Bound both fan-in and the number of open files.
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io::BufReader;
use std::io::BufWriter;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

use exn::OptionExt;
use exn::ensure;

use crate::error::failure;
use crate::*;

pub(crate) type Record = (Vec<u8>, Vec<u8>);
pub(crate) fn write(out: &mut impl Write, k: &[u8], v: &[u8]) -> Result<()> {
    for bytes in [k, v] {
        out.write_all(&u32::try_from(bytes.len()).map_err(failure)?.to_le_bytes())
            .map_err(failure)?;
        out.write_all(bytes).map_err(failure)?;
    }
    Ok(())
}
fn read(r: &mut impl Read, limit: usize) -> Result<Option<Vec<u8>>> {
    let mut b = [0; 4];
    if r.read(&mut b[..1]).map_err(failure)? == 0 {
        return Ok(None);
    }
    r.read_exact(&mut b[1..]).map_err(failure)?;
    let n = u32::from_le_bytes(b) as usize;
    ensure!(n <= limit, EngineError::new("corrupt scratch record"));
    let mut value = vec![0; n];
    r.read_exact(&mut value).map_err(failure)?;
    Ok(Some(value))
}
pub(crate) fn record(r: &mut impl Read) -> Result<Option<Record>> {
    let Some(key) = read(r, 65535)? else {
        return Ok(None);
    };
    Ok(Some((
        key,
        read(r, 64 << 20)?.ok_or_raise(|| EngineError::new("short run"))?,
    )))
}
pub(crate) struct Runs {
    dir: PathBuf,
    buffer: Vec<Record>,
    bytes: usize,
    limit: usize,
    k: usize,
    paths: Vec<(PathBuf, u64)>,
    quota: Option<crate::admission::SpoolQuota>,
}

/// A single externally sorted, duplicate-free run file verified before catalog
/// commit and stream-readable for post-commit LSM index installation.
pub(crate) struct VerifiedSortedRun {
    path: PathBuf,
    bytes: u64,
    quota: Option<crate::admission::SpoolQuota>,
}

impl VerifiedSortedRun {
    pub(crate) fn stream(&self, mut emit: impl FnMut(Record) -> Result<()>) -> Result<()> {
        if self.bytes == 0 {
            return Ok(());
        }
        let mut r = BufReader::new(File::open(&self.path).map_err(failure)?);
        while let Some(rec) = record(&mut r)? {
            emit(rec)?;
        }
        Ok(())
    }
}

impl Drop for VerifiedSortedRun {
    fn drop(&mut self) {
        if self.bytes > 0 {
            let _ = std::fs::remove_file(&self.path);
        }
        if let Some(quota) = self.quota.as_mut() {
            quota.finish(0);
        }
    }
}

impl Drop for Runs {
    fn drop(&mut self) {
        for (p, _) in self.paths.drain(..) {
            let _ = std::fs::remove_file(p);
        }
        if let Some(quota) = self.quota.as_mut() {
            quota.finish(0);
        }
    }
}

impl Runs {
    pub fn new(dir: &Path, memory: usize) -> Self {
        Self {
            dir: dir.into(),
            limit: memory / 8,
            k: (memory / (512 << 10)).clamp(2, 16),
            bytes: 0,
            paths: vec![],
            buffer: vec![],
            quota: None,
        }
    }
    pub fn with_quota(mut self, quota: crate::admission::SpoolQuota) -> Self {
        self.quota = Some(quota);
        self
    }
    pub fn push(&mut self, k: Vec<u8>, v: Vec<u8>) -> Result<()> {
        let size = k.capacity() + v.capacity() + 128;
        if size > self.limit * 2 {
            return Err(failure(CAPACITY));
        }
        if self.bytes + size > self.limit {
            self.flush()?;
        }
        self.bytes += size;
        self.buffer.push((k, v));
        Ok(())
    }
    pub fn flush(&mut self) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        if !self.buffer.is_sorted_by_key(|r| &r.0) {
            self.buffer.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        }
        if (self.paths.len() + 1) * (self.dir.as_os_str().len() + 128) > self.limit / 2 {
            return Err(failure(CAPACITY));
        }
        let disk_bytes: u64 = self
            .buffer
            .iter()
            .map(|(k, v)| (8 + k.len() + v.len()) as u64)
            .sum();
        if let Some(quota) = self.quota.as_mut() {
            quota.reserve(0, disk_bytes, 1, None)?;
        }
        let path = self.dir.join(uuid::Uuid::new_v4().to_string());
        let mut out = BufWriter::new(File::create(&path).map_err(failure)?);
        for (k, v) in self.buffer.drain(..) {
            write(&mut out, &k, &v)?;
        }
        out.flush().map_err(failure)?;
        self.paths.push((path, disk_bytes));
        self.bytes = 0;
        Ok(())
    }
    fn reduce_runs(&mut self) -> Result<()> {
        self.flush()?;
        self.buffer.clear();
        self.buffer.shrink_to_fit();
        while self.paths.len() > self.k {
            let existing = std::mem::take(&mut self.paths);
            let mut next = vec![];
            for group in existing.chunks(self.k) {
                let group_bytes: u64 = group.iter().map(|(_, b)| *b).sum();
                if let Some(quota) = self.quota.as_mut() {
                    quota.reserve(0, group_bytes, 1, None)?;
                }
                let path = self.dir.join(uuid::Uuid::new_v4().to_string());
                let mut out = BufWriter::new(File::create(&path).map_err(failure)?);
                let group_paths: Vec<PathBuf> = group.iter().map(|(p, _)| p.clone()).collect();
                let mut written = 0u64;
                merge(&group_paths, |_, (k, v)| {
                    written += (8 + k.len() + v.len()) as u64;
                    write(&mut out, &k, &v)
                })?;
                out.flush().map_err(failure)?;
                next.push((path, written));
                for (p, b) in group {
                    std::fs::remove_file(p).map_err(failure)?;
                    if let Some(quota) = self.quota.as_mut() {
                        quota.release_partial(0, *b, 1);
                    }
                }
            }
            self.paths = next;
        }
        Ok(())
    }
    /// Merge all runs into a single externally sorted run file while validating
    /// global primary-key uniqueness across all chunks before catalog publication.
    pub fn merge_to_verified_file(mut self) -> Result<VerifiedSortedRun> {
        self.reduce_runs()?;
        if self.paths.is_empty() {
            return Ok(VerifiedSortedRun {
                path: self.dir.join("empty"),
                bytes: 0,
                quota: self.quota.take(),
            });
        }
        let total_bytes: u64 = self.paths.iter().map(|(_, b)| *b).sum();
        if let Some(quota) = self.quota.as_mut() {
            quota.reserve(0, total_bytes, 1, None)?;
        }
        let verified_path = self.dir.join(format!("verified-{}", uuid::Uuid::new_v4()));
        let mut out = BufWriter::new(File::create(&verified_path).map_err(failure)?);
        let input_paths: Vec<PathBuf> = self.paths.iter().map(|(p, _)| p.clone()).collect();
        let mut prev: Option<Vec<u8>> = None;
        let mut written = 0u64;
        merge(&input_paths, |_, (k, v)| {
            ensure!(
                prev.as_ref() != Some(&k),
                EngineError::new("duplicate primary key in initial bootstrap")
            );
            written += (8 + k.len() + v.len()) as u64;
            write(&mut out, &k, &v)?;
            prev = Some(k);
            Ok(())
        })?;
        out.flush().map_err(failure)?;
        for (p, b) in self.paths.drain(..) {
            std::fs::remove_file(p).map_err(failure)?;
            if let Some(quota) = self.quota.as_mut() {
                quota.release_partial(0, b, 1);
            }
        }
        Ok(VerifiedSortedRun {
            path: verified_path,
            bytes: written,
            quota: self.quota.take(),
        })
    }
    pub fn merge(
        mut self,
        partition: Option<usize>,
        mut emit: impl FnMut(Record) -> Result<()>,
    ) -> Result<()> {
        self.reduce_runs()?;
        let raw_paths: Vec<PathBuf> = self.paths.iter().map(|(p, _)| p.clone()).collect();
        let Some(range_limit) = partition else {
            return merge(&raw_paths, |_, r| emit(r));
        };
        // Split the final runs at common PK boundaries. A range stays
        // private even after its output has been uploaded. Only one
        // range's K file handles and heap are needed for the second pass.
        let mut part = 0;
        let mut size = 0;
        let mut prior = vec![];
        let mut writers = BTreeMap::new();
        merge(&raw_paths, |i, (k, v)| {
            if size >= range_limit.min(self.limit) && k != prior {
                close(&mut writers)?;
                part += 1;
                size = 0;
            }
            let w = match writers.entry(i) {
                std::collections::btree_map::Entry::Occupied(o) => o.into_mut(),
                std::collections::btree_map::Entry::Vacant(e) => e.insert(BufWriter::new(
                    File::create(self.dir.join(format!("range-{part}-{i}"))).map_err(failure)?,
                )),
            };
            write(w, &k, &v)?;
            size += k.len() + v.len() + 8;
            prior = k;
            Ok(())
        })?;
        close(&mut writers)?;
        for p in 0..=part {
            let paths = (0..raw_paths.len())
                .map(|i| self.dir.join(format!("range-{p}-{i}")))
                .filter(|path| path.exists())
                .collect::<Vec<_>>();
            merge(&paths, |_, r| emit(r))?;
        }
        Ok(())
    }
}
fn close(map: &mut BTreeMap<usize, BufWriter<File>>) -> Result<()> {
    for (_, mut w) in std::mem::take(map) {
        w.flush().map_err(failure)?;
    }
    Ok(())
}
fn merge(paths: &[PathBuf], mut emit: impl FnMut(usize, Record) -> Result<()>) -> Result<()> {
    let mut heap = BinaryHeap::new();
    let mut readers = Vec::new();
    for (i, p) in paths.iter().enumerate() {
        let mut r = BufReader::new(File::open(p).map_err(failure)?);
        if let Some(k) = read(&mut r, 65535)? {
            heap.push(Reverse((k, i)));
        }
        readers.push(r);
    }
    while let Some(Reverse((k, i))) = heap.pop() {
        let r = &mut readers[i];
        emit(
            i,
            (
                k,
                read(r, 64 << 20)?.ok_or_raise(|| EngineError::new("missing value"))?,
            ),
        )?;
        if let Some(key) = read(r, 65535)? {
            heap.push(Reverse((key, i)));
        }
    }
    Ok(())
}

pub(crate) fn pair(file: u32, pos: u32) -> [u8; 8] {
    let mut bytes = [0; 8];
    bytes[..4].copy_from_slice(&file.to_be_bytes());
    bytes[4..].copy_from_slice(&pos.to_be_bytes());
    bytes
}
pub(crate) fn split(bytes: &[u8]) -> Result<(u32, u32)> {
    ensure!(bytes.len() == 8, EngineError::new("bad location"));
    Ok((
        u32::from_be_bytes(bytes[..4].try_into().map_err(failure)?),
        u32::from_be_bytes(bytes[4..].try_into().map_err(failure)?),
    ))
}
/// Each job has one immutable source generation and a private output
/// namespace. Runs on disk are (source, destination, inclusive end).
pub struct RowRemapTable {
    pub source_gen: Cursor,
    runs: File,
    len: u64,
}
impl RowRemapTable {
    pub(crate) fn build(
        dir: &Path,
        source_gen: Cursor,
        sorted: Runs,
        outputs: &[DataFile],
    ) -> Result<Self> {
        let mut expected = BufReader::new(File::open(dir.join("live")).map_err(failure)?);
        let mut file = BufWriter::new(tempfile::tempfile_in(dir).map_err(failure)?);
        let mut len = 0;
        let mut last = None;
        let mut run = [0; 20];
        let mut count = 0;
        // Destination order is checked independently against the dense
        // positions of every physical output, before source-order RLE.
        let mut inverse = Runs::new(dir, sorted.limit * 8);
        sorted.merge(None, |(src, dst)| {
            let mut old = [0; 8];
            expected.read_exact(&mut old).map_err(failure)?;
            ensure!(src == old, EngineError::new("non-bijective remap source"));
            let (f, p) = split(&src)?;
            let (g, q) = split(&dst)?;
            inverse.push(dst.clone(), vec![])?;
            let consecutive = last.is_some_and(|(a, b, c, d): (u32, u32, u32, u32)| {
                a == f && c == g && b.checked_add(1) == Some(p) && d.checked_add(1) == Some(q)
            });
            if !consecutive {
                if last.is_some() {
                    file.write_all(&run).map_err(failure)?;
                }
                len += 1;
                run[..8].copy_from_slice(&src);
                run[8..16].copy_from_slice(&dst);
            }
            run[16..].copy_from_slice(&p.to_be_bytes());
            last = Some((f, p, g, q));
            count += 1u64;
            Ok(())
        })?;
        ensure!(
            expected.read(&mut [0]).map_err(failure)? == 0,
            EngineError::new("missing remap source")
        );
        if last.is_some() {
            file.write_all(&run).map_err(failure)?;
        }
        file.flush().map_err(failure)?;
        let mut positions = outputs
            .iter()
            .enumerate()
            .flat_map(|(i, f)| (0..f.count).map(move |p| (i, p)));
        inverse.merge(None, |(dst, _)| {
            let (i, p) = positions
                .next()
                .ok_or_raise(|| EngineError::new("extra destination"))?;
            ensure!(
                dst == pair(
                    i.try_into().map_err(failure)?,
                    p.try_into().map_err(failure)?
                ),
                EngineError::new("non-bijective destination")
            );
            Ok(())
        })?;
        ensure!(
            positions.next().is_none() && count == outputs.iter().map(|f| f.count).sum::<u64>(),
            EngineError::new("missing destination")
        );
        Ok(Self {
            source_gen,
            runs: file.into_inner().map_err(failure)?,
            len,
        })
    }
    pub fn lookup(&mut self, id: u32, pos: u32) -> Result<Option<(u32, u32)>> {
        let (mut lo, mut hi) = (0, self.len);
        while lo < hi {
            let mid = (lo + hi) / 2;
            self.runs.seek(SeekFrom::Start(mid * 20)).map_err(failure)?;
            let mut r = [0; 20];
            self.runs.read_exact(&mut r).map_err(failure)?;
            let (f, p) = split(&r[..8])?;
            let end = u32::from_be_bytes(r[16..].try_into().map_err(failure)?);
            if (id, pos) < (f, p) {
                hi = mid;
            } else if (id, pos) > (f, end) {
                lo = mid + 1;
            } else {
                let (g, q) = split(&r[8..16])?;
                return Ok(Some((g, q + (pos - p))));
            }
        }
        Ok(None)
    }
}

#[test]
fn inverse_audit_rejects_equal_length_substitutions() -> Result<()> {
    let dir = tempfile::tempdir().map_err(failure)?;
    let mut live = File::create(dir.path().join("live")).map_err(failure)?;
    for p in 0..4 {
        live.write_all(&pair(10, p)).map_err(failure)?;
    }
    let outputs = [DataFile {
        path: "opaque".into(),
        size: 10,
        count: 4,
        snapshot: 0,
        sequence: 0,
        file_sequence_number: None,
        lsn: 0,
        first_row: None,
        delete: None,
    }];
    for (sources, destinations) in [
        ([3, 2, 1, 0], [2, 3, 0, 1]),
        ([3, 3, 1, 0], [2, 3, 0, 1]),
        ([3, 2, 1, 0], [2, 2, 0, 1]),
    ] {
        let mut runs = Runs::new(dir.path(), 4 << 20);
        for (a, b) in sources.into_iter().zip(destinations) {
            runs.push(pair(10, a).to_vec(), pair(0, b).to_vec())?;
            runs.flush()?;
        }
        let result = RowRemapTable::build(dir.path(), Cursor::default(), runs, &outputs);
        if sources[1] == 3 || destinations[1] == 2 {
            assert!(result.is_err());
            continue;
        }
        let mut map = result?;
        assert_eq!(map.len, 4);
        assert_eq!(map.lookup(10, 0)?, Some((0, 1)));
        assert_eq!(map.lookup(10, 3)?, Some((0, 2)));
        assert_eq!(map.lookup(10, 4)?, None);
    }
    Ok(())
}
