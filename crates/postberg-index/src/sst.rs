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
use std::fs::File;
use std::io::BufWriter;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
#[cfg(not(unix))]
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering as AtomicOrdering;

use datasketches::bloom::BloomFilter;
use datasketches::bloom::BloomFilterBuilder;
use datasketches::xor::XorFilter;
use datasketches::xor::XorFilterBuilder;
use datasketches::xor::XorFilterType;
use exn::ResultExt;
use exn::bail;
use exn::ensure;

use crate::IndexError;
use crate::Result;
use crate::cache::IndexCache;

const SST_MAGIC: [u8; 4] = *b"PBST";
const SST_VERSION: u32 = 1;
const FOOTER_PAYLOAD_SIZE: usize = 48;
const FOOTER_SIZE: usize = FOOTER_PAYLOAD_SIZE + 4;
pub(crate) const DEFAULT_BLOCK_BYTES: usize = 16 << 10;

const ENTRY_TOMBSTONE: u8 = 0;
const ENTRY_VALUE: u8 = 1;

const FILTER_NONE: u8 = 0;
const FILTER_XOR8: u8 = 1;
const FILTER_BLOOM: u8 = 2;

/// Deterministic 64-bit hash used to build and query SST membership filters.
#[inline]
pub(crate) fn hash_key(bytes: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325_u64 ^ (bytes.len() as u64);
    let (chunks, remainder) = bytes.as_chunks::<8>();
    for chunk in chunks {
        let word = u64::from_le_bytes(*chunk);
        h = (h ^ word).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        h = h.rotate_left(31);
    }
    for &b in remainder {
        h = (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
    }
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SstValue {
    Value(Vec<u8>),
    Tombstone,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OwnedEntry {
    pub key: Vec<u8>,
    pub value: SstValue,
}

pub(crate) enum SstFilter {
    None,
    Xor(XorFilter),
    Bloom(BloomFilter),
}

impl SstFilter {
    fn build(hashes: &[u64]) -> Self {
        if hashes.is_empty() {
            return Self::None;
        }
        if hashes.len() >= 16
            && let Ok(xor) = XorFilterBuilder::new(XorFilterType::Xor8)
                .update_hashes(hashes.iter().copied())
                .build()
        {
            return Self::Xor(xor);
        }
        if let Ok(mut bloom) =
            BloomFilterBuilder::with_accuracy(hashes.len().max(1) as u64, 0.01).build()
        {
            for &h in hashes {
                bloom.insert(h);
            }
            return Self::Bloom(bloom);
        }
        Self::None
    }

    #[inline]
    pub(crate) fn contains_hash(&self, hash: u64) -> bool {
        match self {
            Self::None => true,
            Self::Xor(f) => f.contains_hash(hash),
            Self::Bloom(f) => f.contains(hash),
        }
    }

    pub(crate) fn memory_bytes(&self) -> usize {
        let payload = match self {
            Self::None => 0,
            Self::Xor(f) => f.estimated_size(),
            Self::Bloom(f) => f.estimated_size(),
        };
        payload + size_of::<Self>()
    }

    fn encode(&self) -> Vec<u8> {
        match self {
            Self::None => {
                let mut out = Vec::with_capacity(5);
                out.push(FILTER_NONE);
                out.extend_from_slice(&0u32.to_le_bytes());
                out
            }
            Self::Xor(f) => {
                let bytes = f.serialize();
                let mut out = Vec::with_capacity(5 + bytes.len());
                out.push(FILTER_XOR8);
                out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                out.extend_from_slice(&bytes);
                out
            }
            Self::Bloom(f) => {
                let bytes = f.serialize();
                let mut out = Vec::with_capacity(5 + bytes.len());
                out.push(FILTER_BLOOM);
                out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                out.extend_from_slice(&bytes);
                out
            }
        }
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        ensure!(bytes.len() >= 5, IndexError::new("truncated SST filter"));
        let kind = bytes[0];
        let len = u32::from_le_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]) as usize;
        ensure!(
            bytes.len() == 5 + len,
            IndexError::new("corrupt SST filter length")
        );
        let payload = &bytes[5..];
        match kind {
            FILTER_NONE => {
                ensure!(len == 0, IndexError::new("non-empty none filter"));
                Ok(Self::None)
            }
            FILTER_XOR8 => {
                let xor = XorFilter::deserialize(payload)
                    .map_err(|e| IndexError::new(format!("deserialize XOR filter: {e}")))?;
                Ok(Self::Xor(xor))
            }
            FILTER_BLOOM => {
                let bloom = BloomFilter::deserialize(payload)
                    .map_err(|e| IndexError::new(format!("deserialize Bloom filter: {e}")))?;
                Ok(Self::Bloom(bloom))
            }
            _ => bail!(IndexError::new("unknown SST filter kind")),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct BlockHandle {
    pub offset: u64,
    pub payload_len: u32,
    pub first_key: Box<[u8]>,
}

#[derive(Clone, Debug)]
pub(crate) struct BlockIndex {
    pub blocks: Vec<BlockHandle>,
    pub max_key: Box<[u8]>,
    mem_bytes: usize,
}

impl BlockIndex {
    fn new(blocks: Vec<BlockHandle>, max_key: Box<[u8]>) -> Self {
        let key_bytes: usize = blocks.iter().map(|b| b.first_key.len()).sum();
        let mem_bytes =
            size_of::<Self>() + blocks.len() * size_of::<BlockHandle>() + key_bytes + max_key.len();
        Self {
            blocks,
            max_key,
            mem_bytes,
        }
    }

    pub(crate) fn memory_bytes(&self) -> usize {
        self.mem_bytes
    }

    fn find_block(&self, key: &[u8]) -> Option<&BlockHandle> {
        let pos = self.blocks.partition_point(|b| b.first_key.as_ref() <= key);
        if pos == 0 {
            None
        } else {
            self.blocks.get(pos - 1)
        }
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.mem_bytes);
        out.extend_from_slice(&(self.blocks.len() as u32).to_le_bytes());
        for b in &self.blocks {
            out.extend_from_slice(&b.offset.to_le_bytes());
            out.extend_from_slice(&b.payload_len.to_le_bytes());
            out.extend_from_slice(&(b.first_key.len() as u32).to_le_bytes());
            out.extend_from_slice(&b.first_key);
        }
        out.extend_from_slice(&(self.max_key.len() as u32).to_le_bytes());
        out.extend_from_slice(&self.max_key);
        out
    }

    fn decode(mut input: &[u8]) -> Result<Self> {
        let num_blocks = read_u32(&mut input)? as usize;
        ensure!(num_blocks > 0, IndexError::new("empty SST block index"));
        let mut blocks = Vec::with_capacity(num_blocks.min(4096));
        for _ in 0..num_blocks {
            let offset = read_u64(&mut input)?;
            let payload_len = read_u32(&mut input)?;
            let key_len = read_u32(&mut input)? as usize;
            let first_key = read_slice(&mut input, key_len)?.to_vec().into_boxed_slice();
            blocks.push(BlockHandle {
                offset,
                payload_len,
                first_key,
            });
        }
        let max_len = read_u32(&mut input)? as usize;
        let max_key = read_slice(&mut input, max_len)?.to_vec().into_boxed_slice();
        ensure!(
            input.is_empty(),
            IndexError::new("trailing SST block index bytes")
        );
        Ok(Self::new(blocks, max_key))
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct SstFooter {
    pub filter_offset: u64,
    pub filter_len: u32,
    pub index_offset: u64,
    pub index_len: u32,
    pub entry_count: u64,
    pub tombstone_count: u64,
}

impl SstFooter {
    fn encode(self) -> [u8; FOOTER_SIZE] {
        let mut buf = [0u8; FOOTER_SIZE];
        buf[0..8].copy_from_slice(&self.filter_offset.to_le_bytes());
        buf[8..12].copy_from_slice(&self.filter_len.to_le_bytes());
        buf[12..20].copy_from_slice(&self.index_offset.to_le_bytes());
        buf[20..24].copy_from_slice(&self.index_len.to_le_bytes());
        buf[24..32].copy_from_slice(&self.entry_count.to_le_bytes());
        buf[32..40].copy_from_slice(&self.tombstone_count.to_le_bytes());
        buf[40..44].copy_from_slice(&SST_VERSION.to_le_bytes());
        buf[44..48].copy_from_slice(&SST_MAGIC);
        let crc = crc32fast::hash(&buf[..FOOTER_PAYLOAD_SIZE]);
        buf[48..52].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    fn decode(buf: &[u8; FOOTER_SIZE]) -> Result<Self> {
        let expected_crc = u32::from_le_bytes([buf[48], buf[49], buf[50], buf[51]]);
        let actual_crc = crc32fast::hash(&buf[..FOOTER_PAYLOAD_SIZE]);
        ensure!(
            expected_crc == actual_crc,
            IndexError::new("SST footer CRC mismatch")
        );
        ensure!(buf[44..48] == SST_MAGIC, IndexError::new("bad SST magic"));
        let version = u32::from_le_bytes([buf[40], buf[41], buf[42], buf[43]]);
        ensure!(
            version == SST_VERSION,
            IndexError::new("unsupported SST version")
        );
        Ok(Self {
            filter_offset: u64::from_le_bytes(buf[0..8].try_into().unwrap()),
            filter_len: u32::from_le_bytes(buf[8..12].try_into().unwrap()),
            index_offset: u64::from_le_bytes(buf[12..20].try_into().unwrap()),
            index_len: u32::from_le_bytes(buf[20..24].try_into().unwrap()),
            entry_count: u64::from_le_bytes(buf[24..32].try_into().unwrap()),
            tombstone_count: u64::from_le_bytes(buf[32..40].try_into().unwrap()),
        })
    }
}

/// Streams strictly ascending key-value pairs into an immutable SST file on disk.
pub(crate) struct SstBuilder {
    id: u64,
    tmp_path: PathBuf,
    final_path: PathBuf,
    writer: BufWriter<File>,
    offset: u64,
    target_block_bytes: usize,
    sync_on_finish: bool,
    block_buf: Vec<u8>,
    entry_offsets: Vec<u32>,
    current_first_key: Vec<u8>,
    last_key: Vec<u8>,
    blocks: Vec<BlockHandle>,
    hashes: Vec<u64>,
    entry_count: u64,
    tombstone_count: u64,
    committed: bool,
}

impl Drop for SstBuilder {
    fn drop(&mut self) {
        if !self.committed {
            let _ = std::fs::remove_file(&self.tmp_path);
        }
    }
}

impl SstBuilder {
    pub(crate) fn create(
        id: u64,
        dir: &Path,
        sync_on_finish: bool,
        target_block_bytes: usize,
    ) -> Result<Self> {
        let final_path = sst_path(dir, id);
        let tmp_path = dir.join(format!("{id:016x}.sst.tmp"));
        let file = File::create(&tmp_path).or_raise(|| IndexError::new("create temporary SST"))?;
        Ok(Self {
            id,
            tmp_path,
            final_path,
            writer: BufWriter::with_capacity(64 << 10, file),
            offset: 0,
            target_block_bytes: target_block_bytes.max(4 << 10),
            sync_on_finish,
            block_buf: Vec::with_capacity(target_block_bytes.max(4 << 10) + 1024),
            entry_offsets: Vec::with_capacity(256),
            current_first_key: Vec::new(),
            last_key: Vec::new(),
            blocks: Vec::new(),
            hashes: Vec::new(),
            entry_count: 0,
            tombstone_count: 0,
            committed: false,
        })
    }

    pub(crate) fn entry_count(&self) -> u64 {
        self.entry_count
    }

    pub(crate) fn estimated_file_bytes(&self) -> u64 {
        self.offset + self.block_buf.len() as u64 + (self.entry_offsets.len() * 4) as u64
    }

    pub(crate) fn add(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        if self.entry_count > 0 {
            ensure!(
                self.last_key.as_slice() < key,
                IndexError::new("SST keys must be strictly ascending")
            );
        }
        let val_len = value.map_or(0, <[u8]>::len);
        let entry_len = 1 + 4 + 4 + key.len() + val_len;
        if !self.entry_offsets.is_empty()
            && self.block_buf.len() + entry_len + (self.entry_offsets.len() + 1) * 4 + 4
                > self.target_block_bytes
        {
            self.flush_block()?;
        }
        if self.entry_offsets.is_empty() {
            self.current_first_key.clear();
            self.current_first_key.extend_from_slice(key);
        }
        let entry_off = u32::try_from(self.block_buf.len())
            .or_raise(|| IndexError::new("SST block overflow"))?;
        self.entry_offsets.push(entry_off);
        match value {
            Some(v) => {
                self.block_buf.push(ENTRY_VALUE);
                self.block_buf
                    .extend_from_slice(&(key.len() as u32).to_le_bytes());
                self.block_buf
                    .extend_from_slice(&(v.len() as u32).to_le_bytes());
                self.block_buf.extend_from_slice(key);
                self.block_buf.extend_from_slice(v);
            }
            None => {
                self.block_buf.push(ENTRY_TOMBSTONE);
                self.block_buf
                    .extend_from_slice(&(key.len() as u32).to_le_bytes());
                self.block_buf.extend_from_slice(&0u32.to_le_bytes());
                self.block_buf.extend_from_slice(key);
                self.tombstone_count += 1;
            }
        }
        self.last_key.clear();
        self.last_key.extend_from_slice(key);
        self.hashes.push(hash_key(key));
        self.entry_count += 1;
        Ok(())
    }

    fn flush_block(&mut self) -> Result<()> {
        if self.entry_offsets.is_empty() {
            return Ok(());
        }
        for &off in &self.entry_offsets {
            self.block_buf.extend_from_slice(&off.to_le_bytes());
        }
        self.block_buf
            .extend_from_slice(&(self.entry_offsets.len() as u32).to_le_bytes());
        let payload_len = u32::try_from(self.block_buf.len())
            .or_raise(|| IndexError::new("SST block overflow"))?;
        let crc = crc32fast::hash(&self.block_buf);
        self.writer
            .write_all(&self.block_buf)
            .or_raise(|| IndexError::new("write SST block"))?;
        self.writer
            .write_all(&crc.to_le_bytes())
            .or_raise(|| IndexError::new("write SST block CRC"))?;
        self.blocks.push(BlockHandle {
            offset: self.offset,
            payload_len,
            first_key: self.current_first_key.clone().into_boxed_slice(),
        });
        self.offset += u64::from(payload_len) + 4;
        self.block_buf.clear();
        self.entry_offsets.clear();
        Ok(())
    }

    pub(crate) fn finish(mut self, cache: Arc<IndexCache>) -> Result<Arc<SstFile>> {
        ensure!(
            self.entry_count > 0,
            IndexError::new("cannot finish empty SST")
        );
        self.flush_block()?;

        let filter = SstFilter::build(&self.hashes);
        let filter_bytes = filter.encode();
        let filter_offset = self.offset;
        let filter_len = u32::try_from(filter_bytes.len())
            .or_raise(|| IndexError::new("SST filter size overflow"))?;
        let filter_crc = crc32fast::hash(&filter_bytes);
        self.writer
            .write_all(&filter_bytes)
            .or_raise(|| IndexError::new("write SST filter"))?;
        self.writer
            .write_all(&filter_crc.to_le_bytes())
            .or_raise(|| IndexError::new("write SST filter CRC"))?;
        self.offset += u64::from(filter_len) + 4;

        let min_key = self.blocks[0].first_key.clone();
        let max_key = self.last_key.clone().into_boxed_slice();
        let block_index = BlockIndex::new(std::mem::take(&mut self.blocks), max_key.clone());
        let index_bytes = block_index.encode();
        let index_offset = self.offset;
        let index_len = u32::try_from(index_bytes.len())
            .or_raise(|| IndexError::new("SST index size overflow"))?;
        let index_crc = crc32fast::hash(&index_bytes);
        self.writer
            .write_all(&index_bytes)
            .or_raise(|| IndexError::new("write SST index"))?;
        self.writer
            .write_all(&index_crc.to_le_bytes())
            .or_raise(|| IndexError::new("write SST index CRC"))?;
        self.offset += u64::from(index_len) + 4;

        let footer = SstFooter {
            filter_offset,
            filter_len,
            index_offset,
            index_len,
            entry_count: self.entry_count,
            tombstone_count: self.tombstone_count,
        };
        self.writer
            .write_all(&footer.encode())
            .or_raise(|| IndexError::new("write SST footer"))?;
        self.offset += FOOTER_SIZE as u64;
        self.writer
            .flush()
            .or_raise(|| IndexError::new("flush SST writer"))?;
        if self.sync_on_finish {
            self.writer
                .get_ref()
                .sync_all()
                .or_raise(|| IndexError::new("sync SST file"))?;
        }
        // Close write handle before rename (required on non-Unix, clean on Unix).
        let file_size = self.offset;
        let id = self.id;
        let final_path = self.final_path.clone();
        let tmp_path = self.tmp_path.clone();
        self.committed = true;
        drop(self);

        if let Err(e) = std::fs::rename(&tmp_path, &final_path) {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(e).or_raise(|| IndexError::new("install SST file"));
        }

        let reader_file =
            File::open(&final_path).or_raise(|| IndexError::new("reopen SST file"))?;
        cache.insert_filter(id, Arc::new(filter));
        cache.insert_index(id, Arc::new(block_index));
        Ok(Arc::new(SstFile {
            id,
            path: final_path,
            #[cfg(unix)]
            file: reader_file,
            #[cfg(not(unix))]
            file: Mutex::new(reader_file),
            file_size,
            footer,
            min_key,
            max_key,
            cache,
            unlink_on_drop: AtomicBool::new(false),
        }))
    }
}

pub(crate) fn sst_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:016x}.sst"))
}

pub(crate) struct SstFile {
    pub id: u64,
    pub path: PathBuf,
    #[cfg(unix)]
    file: File,
    #[cfg(not(unix))]
    file: Mutex<File>,
    pub file_size: u64,
    pub footer: SstFooter,
    pub min_key: Box<[u8]>,
    pub max_key: Box<[u8]>,
    cache: Arc<IndexCache>,
    unlink_on_drop: AtomicBool,
}

impl Drop for SstFile {
    fn drop(&mut self) {
        if self.unlink_on_drop.load(AtomicOrdering::Acquire) {
            self.cache.evict_sst_metadata(self.id);
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

impl SstFile {
    pub(crate) fn open(id: u64, path: PathBuf, cache: Arc<IndexCache>) -> Result<Arc<Self>> {
        let file = File::open(&path).or_raise(|| IndexError::new("open SST file"))?;
        let file_size = file
            .metadata()
            .or_raise(|| IndexError::new("stat SST file"))?
            .len();
        ensure!(
            file_size >= FOOTER_SIZE as u64,
            IndexError::new("truncated SST file")
        );
        let mut footer_buf = [0u8; FOOTER_SIZE];
        read_exact_at_file(&file, file_size - FOOTER_SIZE as u64, &mut footer_buf)?;
        let footer = SstFooter::decode(&footer_buf)?;
        let data_end = file_size - FOOTER_SIZE as u64;
        ensure!(
            footer
                .filter_offset
                .checked_add(u64::from(footer.filter_len) + 4)
                .is_some_and(|end| end <= data_end)
                && footer
                    .index_offset
                    .checked_add(u64::from(footer.index_len) + 4)
                    .is_some_and(|end| end <= data_end),
            IndexError::new("corrupt SST section bounds")
        );
        let index_bytes = read_checked_section(&file, footer.index_offset, footer.index_len)?;
        let block_index = BlockIndex::decode(&index_bytes)?;
        let min_key = block_index.blocks[0].first_key.clone();
        let max_key = block_index.max_key.clone();
        cache.insert_index(id, Arc::new(block_index));
        Ok(Arc::new(Self {
            id,
            path,
            #[cfg(unix)]
            file,
            #[cfg(not(unix))]
            file: Mutex::new(file),
            file_size,
            footer,
            min_key,
            max_key,
            cache,
            unlink_on_drop: AtomicBool::new(false),
        }))
    }

    pub(crate) fn mark_unlink_on_drop(&self) {
        self.unlink_on_drop.store(true, AtomicOrdering::Release);
    }

    pub(crate) fn metadata_memory_bytes(&self) -> usize {
        size_of::<Self>() + self.min_key.len() + self.max_key.len() + self.path.as_os_str().len()
    }

    pub(crate) fn overlaps(&self, min_key: &[u8], max_key: &[u8]) -> bool {
        self.min_key.as_ref() <= max_key && self.max_key.as_ref() >= min_key
    }

    fn read_checked(&self, offset: u64, len: u32) -> Result<Vec<u8>> {
        let total = usize::try_from(len)
            .or_raise(|| IndexError::new("SST section too large"))?
            .checked_add(4)
            .ok_or_else(|| IndexError::new("SST section overflow"))?;
        let mut buf = vec![0u8; total];
        self.read_exact_at(offset, &mut buf)?;
        let payload_len = total - 4;
        let expected_crc = u32::from_le_bytes([
            buf[payload_len],
            buf[payload_len + 1],
            buf[payload_len + 2],
            buf[payload_len + 3],
        ]);
        let actual_crc = crc32fast::hash(&buf[..payload_len]);
        ensure!(
            expected_crc == actual_crc,
            IndexError::new("SST block CRC mismatch")
        );
        buf.truncate(payload_len);
        Ok(buf)
    }

    #[cfg(unix)]
    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        read_exact_at_file(&self.file, offset, buf)
    }

    #[cfg(not(unix))]
    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        use std::io::Read;
        use std::io::Seek;
        use std::io::SeekFrom;
        let mut file = self.file.lock().unwrap();
        file.seek(SeekFrom::Start(offset))
            .or_raise(|| IndexError::new("seek SST file"))?;
        file.read_exact(buf)
            .or_raise(|| IndexError::new("read SST file"))?;
        Ok(())
    }

    fn filter(&self) -> Result<Arc<SstFilter>> {
        if let Some(f) = self.cache.get_filter(self.id) {
            return Ok(f);
        }
        let bytes = self.read_checked(self.footer.filter_offset, self.footer.filter_len)?;
        let filter = Arc::new(SstFilter::decode(&bytes)?);
        self.cache.insert_filter(self.id, filter.clone());
        Ok(filter)
    }

    pub(crate) fn block_index(&self, fill_cache: bool) -> Result<Arc<BlockIndex>> {
        if let Some(i) = self.cache.get_index(self.id) {
            return Ok(i);
        }
        let bytes = self.read_checked(self.footer.index_offset, self.footer.index_len)?;
        let index = Arc::new(BlockIndex::decode(&bytes)?);
        if fill_cache {
            self.cache.insert_index(self.id, index.clone());
        }
        Ok(index)
    }

    fn data_block(&self, handle: &BlockHandle, fill_cache: bool) -> Result<Arc<[u8]>> {
        if let Some(b) = self.cache.get_block(self.id, handle.offset) {
            return Ok(b);
        }
        let bytes = self.read_checked(handle.offset, handle.payload_len)?;
        let block: Arc<[u8]> = Arc::from(bytes.into_boxed_slice());
        if fill_cache {
            self.cache
                .insert_block(self.id, handle.offset, block.clone());
        }
        Ok(block)
    }

    /// Point lookup using min/max pruning, XOR/Bloom filter, block index, and binary search.
    pub(crate) fn get(&self, key: &[u8], key_hash: u64) -> Result<Option<SstValue>> {
        if key < self.min_key.as_ref() || key > self.max_key.as_ref() {
            return Ok(None);
        }
        if !self.filter()?.contains_hash(key_hash) {
            return Ok(None);
        }
        let index = self.block_index(true)?;
        let Some(handle) = index.find_block(key) else {
            return Ok(None);
        };
        let block = self.data_block(handle, true)?;
        search_block(&block, key)
    }

    pub(crate) fn iter(self: &Arc<Self>, fill_cache: bool) -> Result<SstIter> {
        let index = self.block_index(fill_cache)?;
        Ok(SstIter {
            sst: self.clone(),
            index,
            fill_cache,
            block_idx: 0,
            current_block: None,
            entry_idx: 0,
            entry_count: 0,
            offsets_start: 0,
        })
    }
}

pub(crate) struct SstIter {
    sst: Arc<SstFile>,
    index: Arc<BlockIndex>,
    fill_cache: bool,
    block_idx: usize,
    current_block: Option<Arc<[u8]>>,
    entry_idx: usize,
    entry_count: usize,
    offsets_start: usize,
}

impl SstIter {
    fn load_next_block(&mut self) -> Result<bool> {
        let Some(handle) = self.index.blocks.get(self.block_idx) else {
            self.current_block = None;
            return Ok(false);
        };
        self.block_idx += 1;
        let block = self.sst.data_block(handle, self.fill_cache)?;
        let (entry_count, offsets_start) = parse_block_trailer(&block)?;
        self.current_block = Some(block);
        self.entry_idx = 0;
        self.entry_count = entry_count;
        self.offsets_start = offsets_start;
        Ok(true)
    }
}

impl Iterator for SstIter {
    type Item = Result<OwnedEntry>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if self.entry_idx < self.entry_count {
                let block = self.current_block.as_ref().expect("loaded SST block");
                let idx = self.entry_idx;
                self.entry_idx += 1;
                return Some(decode_entry_at(block, self.offsets_start, idx).map(
                    |(key, value)| OwnedEntry {
                        key: key.to_vec(),
                        value: match value {
                            Some(v) => SstValue::Value(v.to_vec()),
                            None => SstValue::Tombstone,
                        },
                    },
                ));
            }
            match self.load_next_block() {
                Ok(true) => continue,
                Ok(false) => return None,
                Err(e) => {
                    self.entry_idx = self.entry_count;
                    self.block_idx = self.index.blocks.len();
                    return Some(Err(e));
                }
            }
        }
    }
}

fn parse_block_trailer(block: &[u8]) -> Result<(usize, usize)> {
    ensure!(
        block.len() >= 4,
        IndexError::new("truncated SST data block")
    );
    let count_off = block.len() - 4;
    let count = u32::from_le_bytes([
        block[count_off],
        block[count_off + 1],
        block[count_off + 2],
        block[count_off + 3],
    ]) as usize;
    let offsets_bytes = count
        .checked_mul(4)
        .ok_or_else(|| IndexError::new("SST block offset table overflow"))?;
    ensure!(
        offsets_bytes <= count_off,
        IndexError::new("corrupt SST block trailer")
    );
    Ok((count, count_off - offsets_bytes))
}

fn decode_entry_at(
    block: &[u8],
    offsets_start: usize,
    idx: usize,
) -> Result<(&[u8], Option<&[u8]>)> {
    let off_pos = offsets_start + idx * 4;
    let start = u32::from_le_bytes([
        block[off_pos],
        block[off_pos + 1],
        block[off_pos + 2],
        block[off_pos + 3],
    ]) as usize;
    ensure!(
        start + 9 <= offsets_start,
        IndexError::new("corrupt SST entry offset")
    );
    let tag = block[start];
    let key_len = u32::from_le_bytes([
        block[start + 1],
        block[start + 2],
        block[start + 3],
        block[start + 4],
    ]) as usize;
    let val_len = u32::from_le_bytes([
        block[start + 5],
        block[start + 6],
        block[start + 7],
        block[start + 8],
    ]) as usize;
    let key_start = start + 9;
    let key_end = key_start
        .checked_add(key_len)
        .ok_or_else(|| IndexError::new("SST key length overflow"))?;
    let val_end = key_end
        .checked_add(val_len)
        .ok_or_else(|| IndexError::new("SST value length overflow"))?;
    ensure!(
        val_end <= offsets_start,
        IndexError::new("truncated SST entry")
    );
    let key = &block[key_start..key_end];
    let val = match tag {
        ENTRY_VALUE => Some(&block[key_end..val_end]),
        ENTRY_TOMBSTONE => {
            ensure!(val_len == 0, IndexError::new("non-empty tombstone value"));
            None
        }
        _ => bail!(IndexError::new("unknown SST entry tag")),
    };
    Ok((key, val))
}

fn search_block(block: &[u8], target: &[u8]) -> Result<Option<SstValue>> {
    let (count, offsets_start) = parse_block_trailer(block)?;
    let mut lo = 0usize;
    let mut hi = count;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let (key, val) = decode_entry_at(block, offsets_start, mid)?;
        match key.cmp(target) {
            Ordering::Less => lo = mid + 1,
            Ordering::Greater => hi = mid,
            Ordering::Equal => {
                return Ok(Some(match val {
                    Some(v) => SstValue::Value(v.to_vec()),
                    None => SstValue::Tombstone,
                }));
            }
        }
    }
    Ok(None)
}

#[cfg(unix)]
fn read_exact_at_file(file: &File, mut offset: u64, mut buf: &mut [u8]) -> Result<()> {
    use std::os::unix::fs::FileExt;
    while !buf.is_empty() {
        match file.read_at(buf, offset) {
            Ok(0) => bail!(IndexError::new("unexpected EOF reading SST")),
            Ok(n) => {
                offset += n as u64;
                buf = &mut buf[n..];
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e).or_raise(|| IndexError::new("read SST file")),
        }
    }
    Ok(())
}

#[cfg(not(unix))]
fn read_exact_at_file(file: &File, offset: u64, buf: &mut [u8]) -> Result<()> {
    use std::io::Read;
    use std::io::Seek;
    use std::io::SeekFrom;
    let mut f = file;
    f.seek(SeekFrom::Start(offset))
        .or_raise(|| IndexError::new("seek SST file"))?;
    f.read_exact(buf)
        .or_raise(|| IndexError::new("read SST file"))?;
    Ok(())
}

fn read_checked_section(file: &File, offset: u64, len: u32) -> Result<Vec<u8>> {
    let total = usize::try_from(len)
        .or_raise(|| IndexError::new("SST section too large"))?
        .checked_add(4)
        .ok_or_else(|| IndexError::new("SST section overflow"))?;
    let mut buf = vec![0u8; total];
    read_exact_at_file(file, offset, &mut buf)?;
    let payload_len = total - 4;
    let expected_crc = u32::from_le_bytes([
        buf[payload_len],
        buf[payload_len + 1],
        buf[payload_len + 2],
        buf[payload_len + 3],
    ]);
    let actual_crc = crc32fast::hash(&buf[..payload_len]);
    ensure!(
        expected_crc == actual_crc,
        IndexError::new("SST section CRC mismatch")
    );
    buf.truncate(payload_len);
    Ok(buf)
}

fn read_u32(input: &mut &[u8]) -> Result<u32> {
    let bytes = read_slice(input, 4)?;
    Ok(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

fn read_u64(input: &mut &[u8]) -> Result<u64> {
    let bytes = read_slice(input, 8)?;
    Ok(u64::from_le_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]))
}

fn read_slice<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    ensure!(input.len() >= len, IndexError::new("truncated SST section"));
    let (head, tail) = input.split_at(len);
    *input = tail;
    Ok(head)
}
