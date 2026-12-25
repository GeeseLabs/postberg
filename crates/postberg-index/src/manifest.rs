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
use std::collections::HashSet;
use std::fs::File;
use std::io::Write;
use std::path::Path;

use exn::ResultExt;
use exn::ensure;

use crate::Cursor;
use crate::IndexError;
use crate::Result;

const MANIFEST_MAGIC: [u8; 4] = *b"PBIM";
const MANIFEST_VERSION: u32 = 1;
const MANIFEST_FILE: &str = "MANIFEST";
const MANIFEST_TMP: &str = "MANIFEST.tmp";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct TableManifest {
    pub cursor: Cursor,
    pub generation: u64,
    pub levels: Vec<Vec<u64>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ManifestData {
    pub next_sst_id: u64,
    pub tables: BTreeMap<u32, TableManifest>,
}

impl Default for ManifestData {
    fn default() -> Self {
        Self {
            next_sst_id: 1,
            tables: BTreeMap::new(),
        }
    }
}

impl ManifestData {
    pub(crate) fn referenced_sst_ids(&self) -> HashSet<u64> {
        let mut ids = HashSet::new();
        for table in self.tables.values() {
            for level in &table.levels {
                ids.extend(level.iter().copied());
            }
        }
        ids
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(256);
        buf.extend_from_slice(&MANIFEST_MAGIC);
        buf.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
        buf.extend_from_slice(&self.next_sst_id.to_le_bytes());
        buf.extend_from_slice(&(self.tables.len() as u32).to_le_bytes());
        for (&table_id, table) in &self.tables {
            buf.extend_from_slice(&table_id.to_le_bytes());
            buf.extend_from_slice(&table.cursor.lsn.to_le_bytes());
            buf.extend_from_slice(&table.cursor.snapshot.to_le_bytes());
            buf.extend_from_slice(&table.cursor.dictionary);
            buf.extend_from_slice(&table.generation.to_le_bytes());
            buf.extend_from_slice(&(table.levels.len() as u32).to_le_bytes());
            for level in &table.levels {
                buf.extend_from_slice(&(level.len() as u32).to_le_bytes());
                for &sst_id in level {
                    buf.extend_from_slice(&sst_id.to_le_bytes());
                }
            }
        }
        let crc = crc32fast::hash(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());
        buf
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        ensure!(bytes.len() >= 24, IndexError::new("truncated MANIFEST"));
        let payload_len = bytes.len() - 4;
        let expected_crc = u32::from_le_bytes([
            bytes[payload_len],
            bytes[payload_len + 1],
            bytes[payload_len + 2],
            bytes[payload_len + 3],
        ]);
        let actual_crc = crc32fast::hash(&bytes[..payload_len]);
        ensure!(
            expected_crc == actual_crc,
            IndexError::new("MANIFEST CRC mismatch")
        );
        let mut input = &bytes[..payload_len];
        let magic = read_slice(&mut input, 4)?;
        ensure!(
            magic == MANIFEST_MAGIC,
            IndexError::new("bad MANIFEST magic")
        );
        let version = read_u32(&mut input)?;
        ensure!(
            version == MANIFEST_VERSION,
            IndexError::new("unsupported MANIFEST version")
        );
        let mut next_sst_id = read_u64(&mut input)?;
        let table_count = read_u32(&mut input)? as usize;
        let mut tables = BTreeMap::new();
        for _ in 0..table_count {
            let table_id = read_u32(&mut input)?;
            let lsn = read_u64(&mut input)?;
            let snapshot = read_u64(&mut input)?;
            let dict_slice = read_slice(&mut input, 32)?;
            let mut dictionary = [0u8; 32];
            dictionary.copy_from_slice(dict_slice);
            let generation = read_u64(&mut input)?;
            let level_count = read_u32(&mut input)? as usize;
            let mut levels = Vec::with_capacity(level_count);
            for _ in 0..level_count {
                let sst_count = read_u32(&mut input)? as usize;
                let mut level = Vec::with_capacity(sst_count);
                for _ in 0..sst_count {
                    let sst_id = read_u64(&mut input)?;
                    next_sst_id = next_sst_id.max(sst_id.saturating_add(1));
                    level.push(sst_id);
                }
                levels.push(level);
            }
            ensure!(
                tables
                    .insert(
                        table_id,
                        TableManifest {
                            cursor: Cursor {
                                lsn,
                                snapshot,
                                dictionary,
                            },
                            generation,
                            levels,
                        },
                    )
                    .is_none(),
                IndexError::new("duplicate table in MANIFEST")
            );
        }
        ensure!(input.is_empty(), IndexError::new("trailing MANIFEST bytes"));
        Ok(Self {
            next_sst_id: next_sst_id.max(1),
            tables,
        })
    }

    pub(crate) fn load(dir: &Path) -> Result<Self> {
        let path = dir.join(MANIFEST_FILE);
        match std::fs::read(&path) {
            Ok(bytes) => Self::decode(&bytes),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e).or_raise(|| IndexError::new("read MANIFEST")),
        }
    }

    /// Atomically publishes a new manifest via write-tmp, fsync, rename, and dir-sync.
    pub(crate) fn store_atomic(&self, dir: &Path) -> Result<()> {
        let encoded = self.encode();
        let tmp_path = dir.join(MANIFEST_TMP);
        let final_path = dir.join(MANIFEST_FILE);
        let write_result = (|| -> Result<()> {
            let mut file =
                File::create(&tmp_path).or_raise(|| IndexError::new("create MANIFEST.tmp"))?;
            file.write_all(&encoded)
                .or_raise(|| IndexError::new("write MANIFEST.tmp"))?;
            file.sync_all()
                .or_raise(|| IndexError::new("sync MANIFEST.tmp"))?;
            drop(file);
            std::fs::rename(&tmp_path, &final_path)
                .or_raise(|| IndexError::new("rename MANIFEST"))?;
            sync_dir(dir)?;
            Ok(())
        })();
        if write_result.is_err() {
            let _ = std::fs::remove_file(&tmp_path);
        }
        write_result
    }
}

/// Remove unreferenced `.sst` files and leftover `.tmp` files after opening a manifest.
pub(crate) fn sweep_orphans(dir: &Path, live_ids: &HashSet<u64>) -> Result<usize> {
    let mut removed = 0usize;
    let entries = std::fs::read_dir(dir).or_raise(|| IndexError::new("read index directory"))?;
    for entry in entries {
        let entry = entry.or_raise(|| IndexError::new("read index directory entry"))?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if name_str.ends_with(".tmp") {
            let _ = std::fs::remove_file(entry.path());
            removed += 1;
            continue;
        }
        if let Some(stem) = name_str.strip_suffix(".sst")
            && let Ok(id) = u64::from_str_radix(stem, 16)
            && !live_ids.contains(&id)
        {
            let _ = std::fs::remove_file(entry.path());
            removed += 1;
        }
    }
    Ok(removed)
}

#[cfg(unix)]
pub(crate) fn sync_dir(dir: &Path) -> Result<()> {
    let dir_file = File::open(dir).or_raise(|| IndexError::new("open index directory for sync"))?;
    dir_file
        .sync_all()
        .or_raise(|| IndexError::new("sync index directory"))?;
    Ok(())
}

#[cfg(not(unix))]
pub(crate) fn sync_dir(_dir: &Path) -> Result<()> {
    Ok(())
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
    ensure!(input.len() >= len, IndexError::new("truncated MANIFEST"));
    let (head, tail) = input.split_at(len);
    *input = tail;
    Ok(head)
}
