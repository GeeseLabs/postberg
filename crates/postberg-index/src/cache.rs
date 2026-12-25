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

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;

use crate::sst::BlockIndex;
use crate::sst::SstFilter;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum CacheKey {
    DataBlock { sst_id: u64, offset: u64 },
    Filter(u64),
    Index(u64),
}

#[derive(Clone)]
pub(crate) enum CacheValue {
    DataBlock(Arc<[u8]>),
    Filter(Arc<SstFilter>),
    Index(Arc<BlockIndex>),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct CacheStats {
    pub data_block_bytes: usize,
    pub filter_bytes: usize,
    pub index_bytes: usize,
}

impl CacheStats {
    pub(crate) fn total_bytes(self) -> usize {
        self.data_block_bytes
            .saturating_add(self.filter_bytes)
            .saturating_add(self.index_bytes)
    }
}

struct Node {
    key: CacheKey,
    value: CacheValue,
    bytes: usize,
    prev: Option<usize>,
    next: Option<usize>,
}

struct LruInner {
    capacity: usize,
    stats: CacheStats,
    map: HashMap<CacheKey, usize>,
    nodes: Vec<Option<Node>>,
    free: Vec<usize>,
    /// Most recently used node index.
    head: Option<usize>,
    /// Least recently used node index.
    tail: Option<usize>,
}

impl LruInner {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            stats: CacheStats::default(),
            map: HashMap::new(),
            nodes: Vec::new(),
            free: Vec::new(),
            head: None,
            tail: None,
        }
    }

    fn add_bytes(&mut self, key: CacheKey, bytes: usize) {
        match key {
            CacheKey::DataBlock { .. } => {
                self.stats.data_block_bytes = self.stats.data_block_bytes.saturating_add(bytes);
            }
            CacheKey::Filter(_) => {
                self.stats.filter_bytes = self.stats.filter_bytes.saturating_add(bytes);
            }
            CacheKey::Index(_) => {
                self.stats.index_bytes = self.stats.index_bytes.saturating_add(bytes);
            }
        }
    }

    fn sub_bytes(&mut self, key: CacheKey, bytes: usize) {
        match key {
            CacheKey::DataBlock { .. } => {
                self.stats.data_block_bytes = self.stats.data_block_bytes.saturating_sub(bytes);
            }
            CacheKey::Filter(_) => {
                self.stats.filter_bytes = self.stats.filter_bytes.saturating_sub(bytes);
            }
            CacheKey::Index(_) => {
                self.stats.index_bytes = self.stats.index_bytes.saturating_sub(bytes);
            }
        }
    }

    fn detach(&mut self, idx: usize) {
        let (prev, next) = {
            let node = self.nodes[idx].as_ref().expect("live LRU node");
            (node.prev, node.next)
        };
        if let Some(p) = prev {
            self.nodes[p].as_mut().expect("prev LRU node").next = next;
        } else {
            self.head = next;
        }
        if let Some(n) = next {
            self.nodes[n].as_mut().expect("next LRU node").prev = prev;
        } else {
            self.tail = prev;
        }
        let node = self.nodes[idx].as_mut().expect("live LRU node");
        node.prev = None;
        node.next = None;
    }

    fn push_front(&mut self, idx: usize) {
        let old_head = self.head;
        {
            let node = self.nodes[idx].as_mut().expect("live LRU node");
            node.prev = None;
            node.next = old_head;
        }
        if let Some(h) = old_head {
            self.nodes[h].as_mut().expect("old head LRU node").prev = Some(idx);
        } else {
            self.tail = Some(idx);
        }
        self.head = Some(idx);
    }

    fn remove_idx(&mut self, idx: usize) {
        self.detach(idx);
        let node = self.nodes[idx].take().expect("removed LRU node");
        self.map.remove(&node.key);
        self.sub_bytes(node.key, node.bytes);
        self.free.push(idx);
    }

    fn get(&mut self, key: CacheKey) -> Option<CacheValue> {
        let idx = *self.map.get(&key)?;
        if self.head != Some(idx) {
            self.detach(idx);
            self.push_front(idx);
        }
        Some(
            self.nodes[idx]
                .as_ref()
                .expect("live LRU node")
                .value
                .clone(),
        )
    }

    fn insert(&mut self, key: CacheKey, value: CacheValue, bytes: usize) {
        let charge = bytes.max(1);
        if let Some(&idx) = self.map.get(&key) {
            self.remove_idx(idx);
        }
        if charge > self.capacity {
            return;
        }
        while self.stats.total_bytes().saturating_add(charge) > self.capacity {
            let Some(victim) = self.tail else {
                break;
            };
            self.remove_idx(victim);
        }
        let node = Node {
            key,
            value,
            bytes: charge,
            prev: None,
            next: None,
        };
        let idx = if let Some(slot) = self.free.pop() {
            self.nodes[slot] = Some(node);
            slot
        } else {
            let slot = self.nodes.len();
            self.nodes.push(Some(node));
            slot
        };
        self.map.insert(key, idx);
        self.add_bytes(key, charge);
        self.push_front(idx);
    }

    fn remove(&mut self, key: CacheKey) {
        if let Some(&idx) = self.map.get(&key) {
            self.remove_idx(idx);
        }
    }
}

/// Thread-safe, strictly byte-bounded LRU cache for SST data blocks,
/// probabilistic filters, and block indices.
pub(crate) struct IndexCache {
    inner: Mutex<LruInner>,
}

impl IndexCache {
    pub(crate) fn new(capacity_bytes: usize) -> Self {
        Self {
            inner: Mutex::new(LruInner::new(capacity_bytes)),
        }
    }

    pub(crate) fn capacity_bytes(&self) -> usize {
        self.inner.lock().unwrap().capacity
    }

    pub(crate) fn stats(&self) -> CacheStats {
        self.inner.lock().unwrap().stats
    }

    pub(crate) fn get_block(&self, sst_id: u64, offset: u64) -> Option<Arc<[u8]>> {
        match self
            .inner
            .lock()
            .unwrap()
            .get(CacheKey::DataBlock { sst_id, offset })?
        {
            CacheValue::DataBlock(b) => Some(b),
            _ => unreachable!("cache key/value mismatch"),
        }
    }

    pub(crate) fn insert_block(&self, sst_id: u64, offset: u64, block: Arc<[u8]>) {
        let bytes = block.len() + size_of::<Node>();
        self.inner.lock().unwrap().insert(
            CacheKey::DataBlock { sst_id, offset },
            CacheValue::DataBlock(block),
            bytes,
        );
    }

    pub(crate) fn get_filter(&self, sst_id: u64) -> Option<Arc<SstFilter>> {
        match self.inner.lock().unwrap().get(CacheKey::Filter(sst_id))? {
            CacheValue::Filter(f) => Some(f),
            _ => unreachable!("cache key/value mismatch"),
        }
    }

    pub(crate) fn insert_filter(&self, sst_id: u64, filter: Arc<SstFilter>) {
        let bytes = filter.memory_bytes() + size_of::<Node>();
        self.inner.lock().unwrap().insert(
            CacheKey::Filter(sst_id),
            CacheValue::Filter(filter),
            bytes,
        );
    }

    pub(crate) fn get_index(&self, sst_id: u64) -> Option<Arc<BlockIndex>> {
        match self.inner.lock().unwrap().get(CacheKey::Index(sst_id))? {
            CacheValue::Index(i) => Some(i),
            _ => unreachable!("cache key/value mismatch"),
        }
    }

    pub(crate) fn insert_index(&self, sst_id: u64, index: Arc<BlockIndex>) {
        let bytes = index.memory_bytes() + size_of::<Node>();
        self.inner
            .lock()
            .unwrap()
            .insert(CacheKey::Index(sst_id), CacheValue::Index(index), bytes);
    }

    /// Reclaim cached filter and block-index entries promptly when an SST is unlinked.
    pub(crate) fn evict_sst_metadata(&self, sst_id: u64) {
        let mut inner = self.inner.lock().unwrap();
        inner.remove(CacheKey::Filter(sst_id));
        inner.remove(CacheKey::Index(sst_id));
    }
}
