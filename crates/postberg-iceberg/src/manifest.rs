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

//! Unpartitioned Iceberg manifests. Each bounded shard is one Avro OCF
//! block. Field order here is also the binary record order.
use std::collections::BTreeSet;

use exn::OptionExt;
use exn::ensure;
use serde_json::Value;
use serde_json::json;
use uuid::Uuid;

use crate::IcebergError;
use crate::Result;
use crate::State;
use crate::Store;

#[derive(Default)]
struct Avro(Vec<u8>);
impl Avro {
    fn long(&mut self, n: u64) {
        let mut x = (n << 1) ^ (0u64.wrapping_sub(n >> 63));
        while x >= 128 {
            self.0.push(x as u8 | 128);
            x >>= 7
        }
        self.0.push(x as u8);
    }
    fn string(&mut self, s: &str) {
        self.long(s.len() as u64);
        self.0.extend(s.as_bytes());
    }
    fn optional(&mut self, n: Option<u64>) {
        self.long(n.is_some() as u64);
        if let Some(n) = n {
            self.long(n)
        }
    }
    fn file(self, schema: Value, metadata: &[(&str, String)], count: u64) -> Vec<u8> {
        let mut f = Self(b"Obj\x01".to_vec());
        f.long(1 + metadata.len() as u64);
        f.string("avro.schema");
        f.string(&schema.to_string());
        for (key, value) in metadata {
            f.string(key);
            f.string(value)
        }
        f.long(0);
        let marker = Uuid::new_v4().into_bytes();
        f.0.extend(marker);
        if count > 0 {
            f.long(count);
            f.long(self.0.len() as u64);
            f.0.extend(self.0);
            f.0.extend(marker)
        }
        f.0
    }
}
fn field(id: u32, name: &str, ty: &str) -> Value {
    json!({"field-id":id,"name":name,"type":ty})
}
fn opt(id: u32, name: &str, ty: &str) -> Value {
    json!({"field-id":id,"name":name,"type":["null",ty],"default":null})
}
fn record(name: &str, fields: Vec<Value>) -> Value {
    json!({"type":"record","name":name,"fields":fields})
}
fn entry_schema(v3: bool) -> Value {
    let mut fields = vec![
        field(134, "content", "int"),
        field(100, "file_path", "string"),
        field(101, "file_format", "string"),
        json!({"field-id":102,"name":"partition","type":record("r102",vec![])}),
        field(103, "record_count", "long"),
        field(104, "file_size_in_bytes", "long"),
    ];
    if v3 {
        fields.extend([
            opt(142, "first_row_id", "long"),
            opt(143, "referenced_data_file", "string"),
            opt(144, "content_offset", "long"),
            opt(145, "content_size_in_bytes", "long"),
        ])
    }
    record(
        "manifest_entry",
        vec![
            field(0, "status", "int"),
            opt(1, "snapshot_id", "long"),
            opt(3, "sequence_number", "long"),
            opt(4, "file_sequence_number", "long"),
            json!({"field-id":2,"name":"data_file","type":record("r2",fields)}),
        ],
    )
}
fn list_schema(v3: bool) -> Value {
    let mut fields = vec![
        field(500, "manifest_path", "string"),
        field(501, "manifest_length", "long"),
        field(502, "partition_spec_id", "int"),
        field(517, "content", "int"),
        field(515, "sequence_number", "long"),
        field(516, "min_sequence_number", "long"),
        field(503, "added_snapshot_id", "long"),
        field(504, "added_files_count", "int"),
        field(505, "existing_files_count", "int"),
        field(506, "deleted_files_count", "int"),
        field(512, "added_rows_count", "long"),
        field(513, "existing_rows_count", "long"),
        field(514, "deleted_rows_count", "long"),
    ];
    if v3 {
        fields.push(opt(520, "first_row_id", "long"))
    }
    record("manifest_file", fields)
}
pub fn write(store: &dyn Store, s: &State, parent: u64) -> Result<(String, Vec<String>, String)> {
    let base = format!(
        "{}/metadata/{}",
        store.root(),
        s.staging_id
            .as_ref()
            .map(|id| format!("postberg/{id}"))
            .unwrap_or_else(|| Uuid::new_v4().to_string())
    );
    let v3 = s.version == 3;
    let mut list = Avro::default();
    let mut objects = vec![];
    let mut paths = vec![];
    let mut count = 0;
    for deletes in [false, true] {
        let mut seen = BTreeSet::new();
        let mut next_row = if v3 {
            s.first_row
                .ok_or_raise(|| IcebergError::new("missing v3 allocation"))?
        } else {
            0
        };
        let mut shard = 0;
        // The file ID allocator is monotonic. Emitting in ascending order is
        // essential for readers inheriting row IDs from the manifest list.
        let mut extra = Vec::new();
        if deletes {
            for file in s.files.values() {
                for d in s.additional_positions.get(&file.path).into_iter().flatten() {
                    let mut f = file.clone();
                    f.delete = Some(d.clone());
                    extra.push(f);
                }
            }
        }
        let mut inputs = s
            .files
            .iter()
            .map(|(id, f)| (f, false, s.inherited.contains(id)))
            .chain(extra.iter().map(|f| (f, false, false)))
            .chain(s.removed.iter().map(|f| (f, true, false)))
            .peekable();
        while inputs.peek().is_some() {
            let mut body = Avro::default();
            let mut files = [0u64; 3];
            let mut rows = [0u64; 3];
            let mut min_seq = s.sequence;
            let allocation = next_row;
            for (f, removed, inherit) in inputs.by_ref() {
                let delete = if deletes {
                    let Some(d) = &f.delete else { continue };
                    if !seen.insert((&d.path, d.offset)) {
                        continue;
                    }
                    Some(d)
                } else {
                    if !seen.insert((&f.path, 0)) {
                        continue;
                    }
                    None
                };
                let (path, size, n, snapshot, seq, file_seq) = match delete {
                    None => (
                        &f.path,
                        f.size,
                        f.count,
                        f.snapshot,
                        f.sequence,
                        f.file_sequence_number,
                    ),
                    Some(d) => (
                        &d.path,
                        d.size,
                        d.count,
                        d.snapshot,
                        d.sequence,
                        d.file_sequence_number,
                    ),
                };
                let status = if removed {
                    2
                } else {
                    usize::from(snapshot == s.id)
                };
                if v3 && !deletes && (status == 1 || inherit) {
                    ensure!(
                        f.first_row == Some(next_row),
                        IcebergError::new("data file lineage out of allocation order")
                    );
                    next_row = next_row
                        .checked_add(n)
                        .ok_or_raise(|| IcebergError::new("row ID overflow"))?;
                }
                files[status] += 1;
                rows[status] += n;
                if !removed {
                    min_seq = min_seq.min(seq);
                }
                body.long(status as u64);
                body.optional(Some(if removed { s.id } else { snapshot }));
                body.optional(Some(seq));
                body.optional(Some(file_seq.ok_or_raise(|| {
                    IcebergError::new("unknown physical file sequence")
                })?));
                let puffin = delete.is_some_and(|d| d.length != 0);
                body.long(deletes as u64);
                body.string(path);
                body.string(if puffin { "PUFFIN" } else { "PARQUET" });
                body.long(n);
                body.long(size);
                if v3 {
                    body.optional(if !deletes && status != 1 && !inherit {
                        f.first_row
                    } else {
                        None
                    });
                    body.long(puffin as u64);
                    if puffin {
                        body.string(&f.path)
                    }
                    body.optional(delete.filter(|_| puffin).map(|d| d.offset as u64));
                    body.optional(delete.filter(|_| puffin).map(|d| d.length as u64));
                }
                ensure!(
                    body.0.len() <= 2 << 20,
                    IcebergError::new("oversized manifest record")
                );
                if body.0.len() >= 1 << 20 || files.iter().sum::<u64>() >= 1024 {
                    break;
                }
            }
            if files == [0, 0, 0] {
                continue;
            }
            let kind = if deletes { "deletes" } else { "data" };
            let data = body.file(
                entry_schema(v3),
                &[
                    ("schema", s.schema.to_string()),
                    ("schema-id", s.schema["schema-id"].to_string()),
                    ("partition-spec", "[]".into()),
                    ("partition-spec-id", "0".into()),
                    ("format-version", s.version.to_string()),
                    ("content", kind.into()),
                ],
                files.iter().sum(),
            );
            let path = if shard == 0 {
                format!("{base}-{kind}.avro")
            } else {
                format!("{base}-{kind}-{shard}.avro")
            };
            shard += 1;
            paths.push(path.clone());
            list.string(&path);
            for x in [
                data.len() as u64,
                0,
                deletes as u64,
                s.sequence,
                min_seq,
                s.id,
                files[1],
                files[0],
                files[2],
                rows[1],
                rows[0],
                rows[2],
            ] {
                list.long(x)
            }
            if v3 {
                list.optional((!deletes).then_some(allocation))
            }
            ensure!(
                data.len() <= 16 << 20,
                IcebergError::new("oversized manifest shard")
            );
            if shard == 1 {
                objects.push((path, data));
            } else {
                store.put(&path, data)?;
            }
            count += 1;
            ensure!(
                list.0.len() <= 8 << 20,
                IcebergError::new("manifest list capacity exceeded")
            );
        }
        if v3 && !deletes {
            ensure!(
                s.next_row == next_row,
                IcebergError::new("incorrect added-rows")
            );
        }
    }
    let path = format!("{base}-list.avro");
    objects.push((
        path.clone(),
        list.file(
            list_schema(v3),
            &[
                ("snapshot-id", s.id.to_string()),
                (
                    "parent-snapshot-id",
                    if parent == 0 {
                        "null".into()
                    } else {
                        parent.to_string()
                    },
                ),
                ("sequence-number", s.sequence.to_string()),
                ("format-version", s.version.to_string()),
            ],
            count,
        ),
    ));
    use sha2::Digest;
    let hash = hex::encode(sha2::Sha256::digest(&objects.last().unwrap().1));
    std::thread::scope(|scope| -> Result<()> {
        let writes: Vec<_> = objects
            .into_iter()
            .map(|(p, b)| scope.spawn(move || store.put(&p, b)))
            .collect();
        for write in writes {
            write
                .join()
                .map_err(|_| exn::Exn::new(IcebergError::new("manifest worker failed")))??;
        }
        Ok(())
    })?;
    Ok((path, paths, hash))
}

#[test]
fn valid_shorter_container_cannot_hide_declared_entries() -> Result<()> {
    let store = crate::MemoryStore::default();
    let path = "memory://store/manifest";
    let list = "memory://store/list";
    let meta = json!({"format-version":2,"current-schema-id":0,"schemas":[{"schema-id":0}],"last-column-id":1});
    let snap = json!({"snapshot-id":1,"sequence-number":1,"manifest-list":list});
    let empty = Avro::default().file(entry_schema(false), &[], 0);
    for (files, rows, partial) in [(0, 0, false), (1, 0, false), (0, 1, false), (0, 0, true)] {
        let mut object = empty.clone();
        if partial {
            object.push(0x80);
        }
        let mut descriptor = Avro::default();
        descriptor.string(path);
        for value in [object.len() as u64, 0, 0, 1, 1, 1, files, 0, 0, rows, 0, 0] {
            descriptor.long(value);
        }
        store.put(path, object)?;
        store.put(list, descriptor.file(list_schema(false), &[], 1))?;
        let result = crate::raw::read_snapshot(&store, &meta, &snap);
        assert_eq!(result.is_ok(), files == 0 && rows == 0 && !partial);
    }
    Ok(())
}

#[test]
fn physical_applicability_at_equal_and_neighboring_sequences() -> Result<()> {
    use crate::MemoryStore;
    let store = MemoryStore::default();
    let target = "memory://store/data";
    let positions =
        crate::position_deletes(&[(target.to_string(), [0].into_iter().collect())].into())?;
    let size = positions.len() as u64;
    store.put("memory://store/positions", positions)?;
    let meta = json!({"format-version":2,"current-schema-id":0,"schemas":[{"schema-id":0}],"last-column-id":1});
    let snap = json!({"snapshot-id":9,"sequence-number":9,"manifest-list":"memory://store/list"});
    for content in [1, 2] {
        for seq in [4, 5, 6] {
            let mut list = Avro::default();
            for kind in [0, content] {
                let mut m = Avro::default();
                m.long(1);
                m.optional(Some(9));
                m.optional(Some(if kind == 0 { 5 } else { seq }));
                m.optional(Some(9));
                m.long(kind);
                m.string(if kind == 0 {
                    target
                } else {
                    "memory://store/positions"
                });
                m.string("PARQUET");
                m.long(1);
                m.long(size);
                let data = m.file(entry_schema(false), &[], 1);
                let path = format!("memory://store/m{kind}");
                list.string(&path);
                for v in [
                    data.len() as u64,
                    0,
                    u64::from(kind != 0),
                    9,
                    4,
                    9,
                    1,
                    0,
                    0,
                    1,
                    0,
                    0,
                ] {
                    list.long(v);
                }
                store.put(&path, data)?;
            }
            store.put("memory://store/list", list.file(list_schema(false), &[], 2))?;
            let result = crate::read_snapshot(&store, &meta, &snap);
            if content == 2 && seq == 6 {
                assert!(result.unwrap_err().to_string().contains("equality"));
            } else {
                let state = result?;
                assert_eq!(state.masks.contains_key(target), content == 1 && seq >= 5);
                assert_eq!(state.files[&1].file_sequence_number, Some(9));
            }
        }
    }
    Ok(())
}
