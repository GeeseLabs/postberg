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

use std::cmp::Ordering;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Arc;

use crate::Result;
use crate::sst::OwnedEntry;
use crate::sst::SstFile;
use crate::sst::SstIter;
use crate::sst::SstValue;

/// Streams entries across a strictly non-overlapping, key-ordered slice of SSTs,
/// keeping at most one SST iterator and one 16 KiB block buffer active at a time.
pub(crate) struct LevelIter {
    files: Vec<Arc<SstFile>>,
    next_file: usize,
    current: Option<SstIter>,
    fill_cache: bool,
}

impl LevelIter {
    pub(crate) fn new(files: Vec<Arc<SstFile>>, fill_cache: bool) -> Self {
        Self {
            files,
            next_file: 0,
            current: None,
            fill_cache,
        }
    }
}

impl Iterator for LevelIter {
    type Item = Result<OwnedEntry>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(iter) = &mut self.current {
                if let Some(item) = iter.next() {
                    return Some(item);
                }
                self.current = None;
            }
            let file = self.files.get(self.next_file)?;
            self.next_file += 1;
            match file.iter(self.fill_cache) {
                Ok(iter) => self.current = Some(iter),
                Err(e) => {
                    self.next_file = self.files.len();
                    return Some(Err(e));
                }
            }
        }
    }
}

pub(crate) enum RunSource {
    Single(SstIter),
    Level(LevelIter),
}

impl RunSource {
    fn next_entry(&mut self) -> Option<Result<OwnedEntry>> {
        match self {
            Self::Single(i) => i.next(),
            Self::Level(i) => i.next(),
        }
    }
}

struct HeapItem {
    entry: OwnedEntry,
    rank: usize,
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.rank == other.rank && self.entry.key == other.entry.key
    }
}

impl Eq for HeapItem {}

impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        self.entry
            .key
            .cmp(&other.entry.key)
            .then_with(|| self.rank.cmp(&other.rank))
    }
}

/// Streaming k-way merge iterator with newest-rank precedence and optional tombstone filtering.
pub(crate) struct MergeIter {
    sources: Vec<RunSource>,
    heap: BinaryHeap<Reverse<HeapItem>>,
    drop_tombstones: bool,
    failed: bool,
}

impl MergeIter {
    pub(crate) fn new(mut sources: Vec<RunSource>, drop_tombstones: bool) -> Result<Self> {
        let mut heap = BinaryHeap::with_capacity(sources.len());
        for (rank, src) in sources.iter_mut().enumerate() {
            if let Some(res) = src.next_entry() {
                let entry = res?;
                heap.push(Reverse(HeapItem { entry, rank }));
            }
        }
        Ok(Self {
            sources,
            heap,
            drop_tombstones,
            failed: false,
        })
    }

    fn refill(&mut self, rank: usize) -> Result<()> {
        if let Some(res) = self.sources[rank].next_entry() {
            let entry = res?;
            self.heap.push(Reverse(HeapItem { entry, rank }));
        }
        Ok(())
    }
}

impl Iterator for MergeIter {
    type Item = Result<OwnedEntry>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        loop {
            let Reverse(winner) = self.heap.pop()?;
            if let Err(e) = self.refill(winner.rank) {
                self.failed = true;
                return Some(Err(e));
            }
            while let Some(Reverse(peek)) = self.heap.peek() {
                if peek.entry.key != winner.entry.key {
                    break;
                }
                let Reverse(dup) = self.heap.pop().expect("peeked heap item");
                if let Err(e) = self.refill(dup.rank) {
                    self.failed = true;
                    return Some(Err(e));
                }
            }
            if self.drop_tombstones && matches!(winner.entry.value, SstValue::Tombstone) {
                continue;
            }
            return Some(Ok(winner.entry));
        }
    }
}
