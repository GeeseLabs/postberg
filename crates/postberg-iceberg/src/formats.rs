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
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use arrow_array::UInt32Array;
use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::Schema;
use bytes::Bytes;
use exn::OptionExt;
use exn::ResultExt;
use exn::ensure;
use parquet::arrow::ArrowSchemaConverter;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::basic::Compression;
use parquet::basic::LogicalType;
use parquet::basic::VariantType;
use parquet::basic::ZstdLevel;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::ChunkReader;
use parquet::schema::types::ColumnPath;
use parquet::schema::types::SchemaDescriptor;
use parquet::schema::types::Type as ParquetType;
pub use roaring::RoaringTreemap as Roaring64Bitmap;
use serde::Deserialize;
use serde::Serialize;

use crate::IcebergError;
use crate::Result;
pub type Vectors = BTreeMap<String, Roaring64Bitmap>;
const MAGIC: &[u8; 4] = b"PFA1";
const DV_MAGIC: [u8; 4] = 0xD1D33964u32.to_be_bytes();

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct Blob {
    #[serde(rename = "type")]
    kind: String,
    #[serde(
        default,
        alias = "codec",
        alias = "compression",
        skip_serializing_if = "Option::is_none"
    )]
    compression_codec: Option<String>,
    fields: Vec<i32>,
    snapshot_id: i64,
    sequence_number: i64,
    pub offset: usize,
    pub length: usize,
    pub properties: BTreeMap<String, String>,
}
#[derive(Debug, Serialize, Deserialize)]
struct Footer {
    blobs: Vec<Blob>,
}

// One bounded GET, the footer tree and validation of the blob directory,
// or Parquet input and position batches. Only one object is open at a time.
impl crate::DeleteFile {
    pub fn read_scratch(&self) -> Result<usize> {
        ensure!(
            self.size <= 64 << 20,
            IcebergError::new("oversized delete object")
        );
        Ok(4096 + self.size as usize * if self.length == 0 { 3 } else { 8 })
    }
}

pub fn write_puffin(vectors: &Vectors) -> Result<Vec<u8>> {
    let mut data = MAGIC.to_vec();
    let mut blobs = Vec::new();
    for (path, dv) in vectors {
        ensure!(
            dv.max().is_none_or(|p| p <= i64::MAX as u64),
            IcebergError::new("invalid position")
        );
        let offset = data.len();
        let len = u32::try_from(4 + dv.serialized_size())
            .or_raise(|| IcebergError::new("integer out of range"))?;
        data.extend(len.to_be_bytes());
        data.extend(DV_MAGIC);
        dv.serialize_into(&mut data)
            .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
        data.extend(crc32fast::hash(&data[offset + 4..]).to_be_bytes());
        blobs.push(Blob {
            kind: "deletion-vector-v1".into(),
            compression_codec: None,
            fields: vec![2147483545],
            snapshot_id: -1,
            sequence_number: -1,
            offset,
            length: data.len() - offset,
            properties: [
                ("referenced-data-file".into(), path.clone()),
                ("cardinality".into(), dv.len().to_string()),
            ]
            .into(),
        });
    }
    data.extend(MAGIC);
    let json = serde_json::to_vec(&Footer { blobs })
        .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))?;
    data.extend(&json);
    data.extend(
        u32::try_from(json.len())
            .or_raise(|| IcebergError::new("integer out of range"))?
            .to_le_bytes(),
    );
    data.extend([0; 4]);
    data.extend(MAGIC);
    Ok(data)
}
pub fn puffin_blobs(bytes: &[u8]) -> Result<Vec<Blob>> {
    let n = bytes.len();
    ensure!(
        n >= 20
            && bytes.starts_with(MAGIC)
            && bytes.ends_with(MAGIC)
            && bytes[n - 8..n - 4] == [0; 4],
        IcebergError::new("bad Puffin envelope")
    );
    let size = u32::from_le_bytes(
        <[u8; 4]>::try_from(&bytes[n - 12..n - 8])
            .or_raise(|| IcebergError::new("invalid fixed-width field"))?,
    ) as usize;
    ensure!(size <= n - 20, IcebergError::new("invalid footer length"));
    let start = n - 12 - size;
    ensure!(
        &bytes[start - 4..start] == MAGIC,
        IcebergError::new("bad footer magic")
    );
    validate_footer(&bytes[start..n - 12], start - 4)
}
fn validate_footer(json: &[u8], end_of_data: usize) -> Result<Vec<Blob>> {
    let footer: Footer = serde_json::from_slice(json)
        .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))?;
    let mut targets = std::collections::BTreeSet::new();
    let mut end = 4;
    for blob in &footer.blobs {
        ensure!(
            blob.kind == "deletion-vector-v1"
                && blob.fields == [2147483545]
                && blob.compression_codec.is_none()
                && blob
                    .properties
                    .get("referenced-data-file")
                    .is_some_and(|p| !p.is_empty() && targets.insert(p))
                && blob.properties.contains_key("cardinality")
                && blob.length >= 20
                && blob.offset >= end
                && blob.offset <= end_of_data
                && blob.length <= end_of_data - blob.offset,
            IcebergError::new("bad blob bounds or type")
        );
        end = blob.offset + blob.length;
    }
    Ok(footer.blobs)
}
/// Read only the bounded directory. Blob bodies stay on scratch disk.
pub fn spooled_blobs(file: &mut std::fs::File, memory: usize) -> Result<Vec<Blob>> {
    use std::io::Read;
    use std::io::Seek;
    use std::io::SeekFrom;
    let mut magic = [0; 4];
    file.rewind()
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    file.read_exact(&mut magic)
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    let end = usize::try_from(
        file.seek(SeekFrom::End(-12))
            .or_raise(|| IcebergError::new("Iceberg I/O failed"))?,
    )
    .or_raise(|| IcebergError::new("integer out of range"))?;
    let mut trailer = [0; 12];
    file.read_exact(&mut trailer)
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    ensure!(
        &magic == MAGIC && &trailer[8..] == MAGIC && trailer[4..8] == [0; 4],
        IcebergError::new("bad Puffin envelope")
    );
    let n = u32::from_le_bytes(
        <[u8; 4]>::try_from(&trailer[..4])
            .or_raise(|| IcebergError::new("invalid fixed-width field"))?,
    ) as usize;
    ensure!(n + 8 <= end, IcebergError::new("bad Puffin footer length"));
    file.seek(SeekFrom::Start((end - n - 4) as u64))
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    file.read_exact(&mut magic)
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    ensure!(&magic == MAGIC, IcebergError::new("bad footer magic"));
    if n > memory / 32 {
        return Err(crate::error::failure(CompactionCapacity(
            "Puffin footer exceeds decoder capacity",
        )));
    }
    let mut json = vec![0; n];
    file.read_exact(&mut json)
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    validate_footer(&json, end - n - 4)
}

/// Files have at most u32::MAX rows. A nonempty valid DV consequently
/// contains a single high word (zero). Decode its portable Roaring bitmap
/// one container at a time, retaining at most 64K four-byte descriptions.
pub fn stream_vector(
    file: &mut std::fs::File,
    blobs: &[Blob],
    d: &crate::DeleteFile,
    target: &str,
    mut emit: impl FnMut(u32) -> Result<()>,
) -> Result<()> {
    use std::io::BufReader;
    use std::io::Read;
    use std::io::Seek;
    use std::io::SeekFrom;
    fn take<const N: usize>(r: &mut impl Read) -> Result<[u8; N]> {
        let mut bytes = [0; N];
        r.read_exact(&mut bytes)
            .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
        Ok(bytes)
    }
    let blob = blobs
        .iter()
        .find(|b| b.offset == d.offset)
        .ok_or_raise(|| IcebergError::new("missing DV"))?;
    ensure!(
        blob.length == d.length
            && blob.properties["referenced-data-file"] == target
            && blob.properties["cardinality"] == d.count.to_string(),
        IcebergError::new("DV descriptor mismatch")
    );
    file.seek(SeekFrom::Start(d.offset as u64))
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    ensure!(
        u32::from_be_bytes(take(file)?) as usize == d.length - 8,
        IcebergError::new("bad DV length")
    );
    let mut crc = crc32fast::Hasher::new();
    let mut body = (&mut *file).take((d.length - 8) as u64);
    let mut buffer = [0; 8192];
    while body.limit() > 0 {
        let len = body
            .read(&mut buffer)
            .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
        ensure!(len > 0, IcebergError::new("truncated DV"));
        crc.update(&buffer[..len]);
    }
    ensure!(
        crc.finalize().to_be_bytes() == take::<4>(file)?,
        IcebergError::new("bad DV CRC32")
    );
    file.seek(SeekFrom::Start((d.offset + 4) as u64))
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    let mut r = BufReader::new(file).take((d.length - 8) as u64);
    ensure!(
        take::<4>(&mut r)? == DV_MAGIC,
        IcebergError::new("bad DV magic")
    );
    let words = u64::from_le_bytes(take(&mut r)?);
    if words == 0 {
        ensure!(
            r.limit() == 0 && d.count == 0,
            IcebergError::new("invalid empty DV")
        );
        return Ok(());
    }
    ensure!(
        words == 1 && u32::from_le_bytes(take(&mut r)?) == 0,
        IcebergError::new("invalid DV high word")
    );
    const PLAIN: u32 = 12346;
    const RUN: u32 = 12347;
    let cookie = u32::from_le_bytes(take(&mut r)?);
    let runs = cookie & 0xffff == RUN;
    let count = if runs {
        (cookie >> 16) as usize + 1
    } else {
        ensure!(cookie == PLAIN, IcebergError::new("invalid bitmap cookie"));
        u32::from_le_bytes(take(&mut r)?) as usize
    };
    ensure!(count <= 65536, IcebergError::new("too many DV containers"));
    let mut flags = vec![0; count.div_ceil(8)];
    if runs {
        r.read_exact(&mut flags)
            .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    }
    let mut headers = vec![[0; 4]; count];
    for h in &mut headers {
        r.read_exact(h)
            .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    }
    if !runs || count >= 4 {
        for _ in 0..count {
            take::<4>(&mut r)?;
        }
    }
    let mut last = None;
    let mut total = 0;
    for (i, h) in headers.into_iter().enumerate() {
        let key = u16::from_le_bytes(
            <[u8; 2]>::try_from(&h[..2])
                .or_raise(|| IcebergError::new("invalid fixed-width field"))?,
        );
        ensure!(
            last.is_none_or(|k| k < key),
            IcebergError::new("unordered DV")
        );
        last = Some(key);
        // Present a one-container header to the library so it validates
        // array ordering, run bounds and bitmap cardinality.
        let mut header = Vec::with_capacity(16);
        if flags[i / 8] & (1 << (i % 8)) != 0 {
            header.extend(RUN.to_le_bytes());
            header.push(1);
            header.extend(h);
        } else {
            header.extend(PLAIN.to_le_bytes());
            header.extend(1u32.to_le_bytes());
            header.extend(h);
            header.extend(16u32.to_le_bytes());
        }
        let bitmap = roaring::RoaringBitmap::deserialize_from(header.as_slice().chain(&mut r))
            .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
        ensure!(
            bitmap.len()
                == u64::from(u16::from_le_bytes(
                    <[u8; 2]>::try_from(&h[2..])
                        .or_raise(|| IcebergError::new("invalid fixed-width field"))?
                )) + 1,
            IcebergError::new("invalid DV container cardinality")
        );
        total += bitmap.len();
        for pos in bitmap {
            emit(pos)?;
        }
    }
    ensure!(
        r.limit() == 0 && total == d.count,
        IcebergError::new("DV cardinality mismatch")
    );
    Ok(())
}

pub fn checked_vector(
    bytes: &[u8],
    d: &crate::DeleteFile,
    target: &str,
) -> Result<Roaring64Bitmap> {
    indexed_vector(bytes, &puffin_blobs(bytes)?, d, target)
}

// puffin_blobs has checked that the ranges are sorted and disjoint.
pub fn indexed_vector(
    bytes: &[u8],
    blobs: &[Blob],
    d: &crate::DeleteFile,
    target: &str,
) -> Result<Roaring64Bitmap> {
    ensure!(
        bytes.len() as u64 == d.size,
        IcebergError::new("Puffin length mismatch")
    );
    let blob = &blobs[blobs
        .binary_search_by_key(&d.offset, |b| b.offset)
        .ok()
        .ok_or_raise(|| IcebergError::new("Puffin descriptor mismatch"))?];
    ensure!(
        blob.length == d.length
            && blob.properties["referenced-data-file"] == target
            && blob.properties["cardinality"] == d.count.to_string(),
        IcebergError::new("Puffin descriptor mismatch")
    );
    let dv = read_vector(&bytes[blob.offset..blob.offset + blob.length])?;
    ensure!(
        dv.len() == d.count,
        IcebergError::new("DV cardinality mismatch")
    );
    Ok(dv)
}
pub fn read_vector(b: &[u8]) -> Result<Roaring64Bitmap> {
    ensure!(
        b.len() >= 20
            && b[4..8] == DV_MAGIC
            && u32::from_be_bytes(
                <[u8; 4]>::try_from(&b[..4])
                    .or_raise(|| IcebergError::new("invalid fixed-width field"))?
            ) as usize
                == b.len() - 8,
        IcebergError::new("bad DV envelope")
    );
    let end = b.len() - 4;
    ensure!(
        crc32fast::hash(&b[4..end]).to_be_bytes() == b[end..],
        IcebergError::new("bad DV CRC32")
    );
    let mut bitmap = &b[8..end];
    let dv = Roaring64Bitmap::deserialize_from(&mut bitmap)
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    ensure!(
        bitmap.is_empty() && dv.max().is_none_or(|p| p <= i64::MAX as u64),
        IcebergError::new("invalid Roaring64 payload")
    );
    Ok(dv)
}
pub fn read_puffin(bytes: &[u8]) -> Result<Vectors> {
    let mut out = Vectors::new();
    for b in puffin_blobs(bytes)? {
        let path = b
            .properties
            .get("referenced-data-file")
            .ok_or_raise(|| IcebergError::new("missing DV path"))?;
        let dv = read_vector(&bytes[b.offset..b.offset + b.length])?;
        ensure!(
            b.properties.get("cardinality") == Some(&dv.len().to_string()),
            IcebergError::new("invalid cardinality")
        );
        ensure!(
            out.insert(path.clone(), dv).is_none(),
            IcebergError::new("duplicate DV")
        );
    }
    Ok(out)
}

fn annotated_parquet_schema(arrow_schema: &Schema) -> Result<Option<SchemaDescriptor>> {
    let has_extensions = arrow_schema.fields().iter().any(|field| {
        matches!(
            field
                .metadata()
                .get("ARROW:extension:name")
                .map(String::as_str),
            Some("arrow.uuid" | "parquet.variant")
        )
    });
    if !has_extensions {
        return Ok(None);
    }
    let converted = ArrowSchemaConverter::new()
        .convert(arrow_schema)
        .or_raise(|| IcebergError::new("Parquet schema conversion failed"))?;
    let root = converted.root_schema();
    let mut fields = Vec::with_capacity(root.get_fields().len());
    for (pq_field, arrow_field) in root.get_fields().iter().zip(arrow_schema.fields()) {
        let ext = arrow_field
            .metadata()
            .get("ARROW:extension:name")
            .map(String::as_str);
        let updated = match ext {
            Some("arrow.uuid") if pq_field.is_primitive() => {
                let info = pq_field.get_basic_info();
                Arc::new(
                    ParquetType::primitive_type_builder(
                        pq_field.name(),
                        pq_field.get_physical_type(),
                    )
                    .with_length(16)
                    .with_repetition(info.repetition())
                    .with_logical_type(Some(LogicalType::Uuid))
                    .with_id(info.has_id().then(|| info.id()))
                    .build()
                    .or_raise(|| IcebergError::new("Parquet UUID schema annotation failed"))?,
                )
            }
            Some("parquet.variant") if pq_field.is_group() => {
                let info = pq_field.get_basic_info();
                Arc::new(
                    ParquetType::group_type_builder(pq_field.name())
                        .with_repetition(info.repetition())
                        .with_logical_type(Some(LogicalType::Variant(VariantType {
                            specification_version: Some(1),
                        })))
                        .with_id(info.has_id().then(|| info.id()))
                        .with_fields(pq_field.get_fields().to_vec())
                        .build()
                        .or_raise(|| {
                            IcebergError::new("Parquet Variant schema annotation failed")
                        })?,
                )
            }
            _ => Arc::clone(pq_field),
        };
        fields.push(updated);
    }
    let root = ParquetType::group_type_builder(root.name())
        .with_fields(fields)
        .build()
        .or_raise(|| IcebergError::new("Parquet root schema build failed"))?;
    Ok(Some(SchemaDescriptor::new(Arc::new(root))))
}

fn parquet(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut props = WriterProperties::builder().set_compression(Compression::ZSTD(
        ZstdLevel::try_new(1).or_raise(|| IcebergError::new("Parquet operation failed"))?,
    ));
    // A maximum such as all 0xff cannot be rounded up after truncation.
    // Page and chunk statistics can then duplicate an entire jumbo row,
    // exceeding the 128 MiB recovery limit even with compressed data.
    if batch.get_array_memory_size() >= 256 << 10 {
        for field in batch.schema().fields() {
            match field.data_type() {
                DataType::Binary | DataType::Utf8 => {
                    props = props.set_column_statistics_enabled(
                        field.name().as_str().into(),
                        EnabledStatistics::None,
                    );
                }
                DataType::Struct(children) => {
                    for child in children {
                        if matches!(child.data_type(), DataType::Binary | DataType::Utf8) {
                            props = props.set_column_statistics_enabled(
                                ColumnPath::new(vec![field.name().clone(), child.name().clone()]),
                                EnabledStatistics::None,
                            );
                        }
                    }
                }
                _ => {}
            }
        }
    }
    let mut options = ArrowWriterOptions::new().with_properties(props.build());
    if let Some(parquet_schema) = annotated_parquet_schema(batch.schema().as_ref())? {
        options = options.with_parquet_schema(parquet_schema);
    }
    let mut writer = ArrowWriter::try_new_with_options(Vec::new(), batch.schema(), options)
        .or_raise(|| IcebergError::new("Parquet operation failed"))?;
    writer
        .write(batch)
        .or_raise(|| IcebergError::new("Parquet operation failed"))?;
    writer
        .into_inner()
        .or_raise(|| IcebergError::new("Parquet operation failed"))
}
/// Keys must use the same order-preserving encoding as the primary index.
pub fn sorted_parquet<K: Ord>(batch: &RecordBatch, keys: &[K]) -> Result<Vec<u8>> {
    ensure!(
        keys.len() == batch.num_rows(),
        IcebergError::new("key count mismatch")
    );
    if keys.is_sorted() {
        return parquet(batch);
    }
    let mut order: Vec<u32> = (0..u32::try_from(keys.len())
        .or_raise(|| IcebergError::new("integer out of range"))?)
        .collect();
    order.sort_by_key(|&i| &keys[i as usize]);
    parquet(
        &arrow_select::take::take_record_batch(batch, &UInt32Array::from(order))
            .or_raise(|| IcebergError::new("Arrow operation failed"))?,
    )
}
pub fn position_deletes(vectors: &Vectors) -> Result<Vec<u8>> {
    let mut paths = vec![];
    let mut pos = vec![];
    for (path, dv) in vectors {
        for p in dv {
            paths.push(path.as_str());
            pos.push(i64::try_from(p).or_raise(|| IcebergError::new("integer out of range"))?)
        }
    }
    let field = |name: &str, dt, id: i32| {
        Field::new(name, dt, false).with_metadata(HashMap::from([(
            "PARQUET:field_id".to_string(),
            id.to_string(),
        )]))
    };
    let schema = Schema::new(vec![
        field("file_path", DataType::Utf8, 2147483546),
        field("pos", DataType::Int64, 2147483545),
    ]);
    parquet(
        &RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(StringArray::from(paths)),
                Arc::new(Int64Array::from(pos)),
            ],
        )
        .or_raise(|| IcebergError::new("Arrow operation failed"))?,
    )
}
/// Resolve a physical Parquet column without relying on names or order.
pub fn field_by_id(batch: &RecordBatch, id: i32) -> Result<Option<&dyn Array>> {
    let mut column = None;
    for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
        if let Some(value) = field.metadata().get("PARQUET:field_id")
            && value
                .parse::<i32>()
                .or_raise(|| IcebergError::new("invalid integer"))?
                == id
        {
            ensure!(
                column.replace(array.as_ref()).is_none(),
                IcebergError::new(format!("ambiguous field ID {id}"))
            );
        }
    }
    Ok(column)
}
pub fn read_positions(bytes: Bytes) -> Result<Vectors> {
    let mut remaining = crate::MASK_LIMIT;
    read_positions_with(bytes, |n| {
        remaining = remaining
            .checked_sub(n)
            .ok_or_raise(|| IcebergError::new("delete mask capacity exceeded"))?;
        Ok(())
    })
}

// Match validate_capacity's per-target and sparse-position accounting.
// The caller owns the aggregate reservation across all delete objects.
pub fn read_positions_with(
    bytes: Bytes,
    charge: impl FnMut(usize) -> Result<()>,
) -> Result<Vectors> {
    Ok(read_positions_filtered(bytes, |_| true, charge)?.0)
}

/// Decode position deletes, counting every record in the file for count
/// validation while materializing and charging only entries whose target path
/// satisfies `keep`.
pub fn read_positions_filtered(
    bytes: Bytes,
    mut keep: impl FnMut(&str) -> bool,
    mut charge: impl FnMut(usize) -> Result<()>,
) -> Result<(Vectors, u64)> {
    let mut out = Vectors::new();
    let mut total = 0u64;
    for b in parquet_batches(bytes)? {
        let b = b.or_raise(|| IcebergError::new("Arrow operation failed"))?;
        visit_positions(&b, |path, pos| {
            total = total
                .checked_add(1)
                .ok_or_raise(|| IcebergError::new("position count overflow"))?;
            if !keep(path) {
                return Ok(());
            }
            // A position outside the writer's u32 row range may allocate
            // another high-word entry in the Roaring treemap.
            let growth = crate::POSITION_COST
                + if pos > u32::MAX as u64 {
                    crate::TARGET_COST
                } else {
                    0
                };
            if let Some(mask) = out.get_mut(path) {
                charge(growth)?;
                mask.insert(pos);
            } else {
                charge(path.len() + crate::TARGET_COST + growth)?;
                out.entry(path.to_owned()).or_default().insert(pos);
            }
            Ok(())
        })?;
    }
    Ok((out, total))
}

pub fn visit_positions(
    b: &RecordBatch,
    mut visit: impl FnMut(&str, u64) -> Result<()>,
) -> Result<()> {
    let paths = field_by_id(b, 2147483546)?
        .ok_or_raise(|| IcebergError::new("missing file_path"))?
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_raise(|| IcebergError::new("invalid path"))?;
    let positions = field_by_id(b, 2147483545)?
        .ok_or_raise(|| IcebergError::new("missing pos"))?
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_raise(|| IcebergError::new("invalid position"))?;
    for i in 0..b.num_rows() {
        ensure!(
            !paths.is_null(i) && !positions.is_null(i) && !paths.value(i).is_empty(),
            IcebergError::new("invalid position delete")
        );
        let path = paths.value(i);
        let pos = u64::try_from(positions.value(i))
            .or_raise(|| IcebergError::new("integer out of range"))?;
        visit(path, pos)?;
    }
    Ok(())
}
/// Inspect the immutable spool before handing any column page to Arrow.
/// One dictionary and one data page per column may remain live at once.
/// A repeated byte-array dictionary entry can expand to the full dictionary
/// on *each* row, regardless of the encoded index width or compression.
pub fn admitted_batches(
    file: std::fs::File,
    memory: usize,
) -> Result<parquet::arrow::arrow_reader::ParquetRecordBatchReader> {
    checked_batches(
        file.try_clone()
            .or_raise(|| IcebergError::new("Iceberg I/O failed"))?,
        file,
        memory,
    )
}

fn checked_batches<R: ChunkReader + 'static>(
    source: R,
    mut file: impl std::io::Read + std::io::Seek,
    memory: usize,
) -> Result<parquet::arrow::arrow_reader::ParquetRecordBatchReader> {
    use std::io::BufReader;
    use std::io::Read;
    use std::io::Seek;
    use std::io::SeekFrom;

    use parquet_format_safe::Encoding;
    use parquet_format_safe::PageHeader;
    use parquet_format_safe::PageType;
    use parquet_format_safe::thrift::protocol::TCompactInputProtocol;
    let mut head = [0; 4];
    file.rewind()
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    file.read_exact(&mut head)
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    ensure!(
        &head == b"PAR1",
        IcebergError::new("bad Parquet header magic")
    );
    let end = file
        .seek(SeekFrom::End(-8))
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    let mut tail = [0; 8];
    file.read_exact(&mut tail)
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    ensure!(
        &tail[4..] == b"PAR1",
        IcebergError::new("bad Parquet trailer magic")
    );
    let footer = u32::from_le_bytes(
        <[u8; 4]>::try_from(&tail[..4])
            .or_raise(|| IcebergError::new("invalid fixed-width field"))?,
    ) as usize;
    ensure!(
        end >= 4 && footer as u64 <= end - 4,
        IcebergError::new("bad Parquet footer length")
    );
    if footer > memory / 16 {
        return Err(crate::error::failure(CompactionCapacity(
            "Parquet footer exceeds decoder capacity",
        )));
    }
    let builder = ParquetRecordBatchReaderBuilder::try_new(source)
        .or_raise(|| IcebergError::new("Parquet operation failed"))?;
    let mut input = BufReader::new(file);
    let mut batch = 1024;
    for group in builder.metadata().row_groups() {
        let mut pages = 0usize;
        let mut row = 128usize;
        for col in group.columns() {
            ensure!(
                col.column_descr().max_rep_level() == 0,
                IcebergError::new("nested compaction input")
            );
            let (start, size) = col.byte_range();
            let stop = start
                .checked_add(size)
                .filter(|n| *n <= end - footer as u64)
                .ok_or_raise(|| IcebergError::new("invalid column range"))?;
            input
                .seek(SeekFrom::Start(start))
                .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
            let mut dict = 0usize;
            let mut page = 0usize;
            let mut width = 32usize;
            let mut seen_values = 0usize;
            while input
                .stream_position()
                .or_raise(|| IcebergError::new("Iceberg I/O failed"))?
                < stop
            {
                let mut protocol = TCompactInputProtocol::new(
                    (&mut input).take((memory / 16) as u64),
                    memory / 16,
                );
                let h = PageHeader::read_from_in_protocol(&mut protocol)
                    .or_raise(|| IcebergError::new("Thrift operation failed"))?;
                let raw = usize::try_from(h.uncompressed_page_size)
                    .or_raise(|| IcebergError::new("integer out of range"))?;
                let wire = usize::try_from(h.compressed_page_size)
                    .or_raise(|| IcebergError::new("integer out of range"))?;
                let bytes = raw
                    .checked_add(wire)
                    .ok_or_raise(|| IcebergError::new("page size overflow"))?;
                let present_headers = usize::from(h.dictionary_page_header.is_some())
                    + usize::from(h.data_page_header.is_some())
                    + usize::from(h.data_page_header_v2.is_some())
                    + usize::from(h.index_page_header.is_some());
                ensure!(
                    present_headers == 1,
                    IcebergError::new("inconsistent page header")
                );
                if h.type_ == PageType::DICTIONARY_PAGE {
                    let d = h
                        .dictionary_page_header
                        .ok_or_raise(|| IcebergError::new("missing dictionary page header"))?;
                    ensure!(dict == 0, IcebergError::new("duplicate dictionary"));
                    let entries = usize::try_from(d.num_values)
                        .or_raise(|| IcebergError::new("integer out of range"))?
                        .checked_mul(16)
                        .ok_or_raise(|| IcebergError::new("dictionary size overflow"))?;
                    dict = bytes
                        .checked_add(entries)
                        .ok_or_raise(|| IcebergError::new("dictionary budget overflow"))?;
                } else {
                    let (encoding, num_values) = if h.type_ == PageType::DATA_PAGE {
                        let d = h
                            .data_page_header
                            .ok_or_raise(|| IcebergError::new("missing data page header"))?;
                        (
                            d.encoding,
                            usize::try_from(d.num_values)
                                .or_raise(|| IcebergError::new("integer out of range"))?,
                        )
                    } else if h.type_ == PageType::DATA_PAGE_V2 {
                        let d = h
                            .data_page_header_v2
                            .ok_or_raise(|| IcebergError::new("missing data page v2 header"))?;
                        (
                            d.encoding,
                            usize::try_from(d.num_values)
                                .or_raise(|| IcebergError::new("integer out of range"))?,
                        )
                    } else {
                        exn::bail!(IcebergError::new("unsupported page"))
                    };
                    seen_values = seen_values
                        .checked_add(num_values)
                        .ok_or_raise(|| IcebergError::new("page value count overflow"))?;
                    // ByteArrayDecoderDeltaLength and DeltaByteArrayDecoder
                    // allocate page-wide Vec<i32> arrays sized from encoded
                    // stream headers independent of the outer page header.
                    ensure!(
                        !matches!(
                            encoding,
                            Encoding::DELTA_LENGTH_BYTE_ARRAY | Encoding::DELTA_BYTE_ARRAY
                        ),
                        IcebergError::new("unbounded delta byte array encoding")
                    );
                    if col.column_type() == parquet::basic::Type::BYTE_ARRAY {
                        ensure!(
                            matches!(
                                encoding,
                                Encoding::PLAIN
                                    | Encoding::PLAIN_DICTIONARY
                                    | Encoding::RLE_DICTIONARY
                            ),
                            IcebergError::new("unbounded byte array encoding")
                        );
                    } else if col.column_type() == parquet::basic::Type::FIXED_LEN_BYTE_ARRAY {
                        ensure!(
                            matches!(
                                encoding,
                                Encoding::PLAIN
                                    | Encoding::PLAIN_DICTIONARY
                                    | Encoding::RLE_DICTIONARY
                                    | Encoding::BYTE_STREAM_SPLIT
                            ),
                            IcebergError::new("unbounded fixed-length byte array encoding")
                        );
                    }
                    page = page.max(bytes);
                }
                if col.column_type() == parquet::basic::Type::BYTE_ARRAY {
                    width = width.max(
                        raw.checked_add(8)
                            .ok_or_raise(|| IcebergError::new("row width overflow"))?,
                    );
                } else if col.column_type() == parquet::basic::Type::FIXED_LEN_BYTE_ARRAY {
                    width = width.max(
                        usize::try_from(col.column_descr().type_length())
                            .or_raise(|| IcebergError::new("integer out of range"))?,
                    );
                }
                input
                    .seek_relative(
                        i64::try_from(wire)
                            .or_raise(|| IcebergError::new("integer out of range"))?,
                    )
                    .or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
            }
            ensure!(
                input
                    .stream_position()
                    .or_raise(|| IcebergError::new("Iceberg I/O failed"))?
                    == stop,
                IcebergError::new("truncated page")
            );
            let expected_values = usize::try_from(col.num_values())
                .or_raise(|| IcebergError::new("integer out of range"))?;
            ensure!(
                seen_values == expected_values && col.num_values() == group.num_rows(),
                IcebergError::new("invalid page value count")
            );
            pages = pages
                .checked_add(page)
                .and_then(|n| n.checked_add(dict))
                .and_then(|n| n.checked_add(4096))
                .ok_or_raise(|| IcebergError::new("row group page budget overflow"))?;
            row = row
                .checked_add(width)
                .ok_or_raise(|| IcebergError::new("row budget overflow"))?;
        }
        // Half the worker stays available for runs, typed row copies and
        // the codec. Charge double for Arrow buffer growth.
        let room = (memory / 2)
            .checked_sub(pages + 4 * footer)
            .ok_or(CompactionCapacity(
                "Parquet page expansion exceeds compaction capacity",
            ))
            .or_raise(|| IcebergError::new("compaction capacity exceeded"))?;
        batch = batch.min(room / (2 * row));
        ensure!(
            batch > 0,
            crate::error::failure(CompactionCapacity("Arrow row exceeds compaction capacity"))
        );
    }
    builder
        .with_batch_size(batch)
        .build()
        .or_raise(|| IcebergError::new("Parquet operation failed"))
}

/// Returned when a compaction read or rewrite deterministically exceeds the
/// worker's configured capacity bound (for example, an oversized single row
/// or Parquet page expansion).
#[derive(Debug)]
pub struct CompactionCapacity(pub &'static str);
impl std::fmt::Display for CompactionCapacity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for CompactionCapacity {}

pub fn parquet_batches(
    bytes: Bytes,
) -> Result<parquet::arrow::arrow_reader::ParquetRecordBatchReader> {
    checked_batches(bytes.clone(), std::io::Cursor::new(bytes), 512 << 20)
}
pub fn read_parquet(bytes: Bytes) -> Result<Vec<RecordBatch>> {
    ParquetRecordBatchReaderBuilder::try_new(bytes)
        .or_raise(|| IcebergError::new("Parquet operation failed"))?
        .build()
        .or_raise(|| IcebergError::new("Parquet operation failed"))?
        .collect::<std::result::Result<_, _>>()
        .or_raise(|| IcebergError::new("read Parquet batches"))
}
pub fn point_read<R: ChunkReader + 'static>(
    input: R,
    pos: u32,
    ids: &[i32],
) -> Result<RecordBatch> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(input)
        .or_raise(|| IcebergError::new("Parquet operation failed"))?;
    let indices = builder
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(i, f)| {
            let id = f.metadata().get("PARQUET:field_id")?.parse().ok()?;
            ids.contains(&id).then_some(i)
        });
    let mask = parquet::arrow::ProjectionMask::roots(builder.parquet_schema(), indices);
    builder
        .with_projection(mask)
        .with_offset(pos as usize)
        .with_limit(1)
        .build()
        .or_raise(|| IcebergError::new("Parquet operation failed"))?
        .next()
        .ok_or_raise(|| IcebergError::new("position out of bounds"))?
        .or_raise(|| IcebergError::new("Arrow operation failed"))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn vectors() -> Vectors {
        [
            ("z".into(), [5, 1, 3].into_iter().collect()),
            ("a".into(), [1 << 35, 0].into_iter().collect()),
        ]
        .into()
    }
    #[test]
    fn multi_dv() -> Result<()> {
        let mut b = write_puffin(&vectors())?;
        let blobs = puffin_blobs(&b)?;
        assert_eq!(blobs.len(), 2);
        assert_eq!(blobs[1].offset, 4 + blobs[0].length);
        assert_eq!(b[8..12], [0xd1, 0xd3, 0x39, 0x64]);
        assert_eq!(b[12..20], 2u64.to_le_bytes());
        assert_eq!(read_puffin(&b)?, vectors());
        for i in 0..b.len() {
            assert!(read_puffin(&b[..i]).is_err())
        }
        b[20] ^= 1;
        assert!(read_puffin(&b).unwrap_err().to_string().contains("CRC"));
        Ok(())
    }
    #[test]
    fn sort_and_zstd() -> Result<()> {
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from(vec![5, -9, 2])) as arrow_array::ArrayRef,
        )])
        .or_raise(|| IcebergError::new("Arrow operation failed"))?;
        let bytes = Bytes::from(sorted_parquet(&batch, &[5, -9, 2])?);
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
            .or_raise(|| IcebergError::new("Parquet operation failed"))?;
        assert!(matches!(
            reader.metadata().row_group(0).column(0).compression(),
            Compression::ZSTD(_)
        ));
        assert_eq!(
            read_parquet(bytes)?[0].column(0).as_ref(),
            &Int64Array::from(vec![-9, 2, 5]) as &dyn Array
        );
        Ok(())
    }
    #[test]
    fn merged_deletes() -> Result<()> {
        let b = Bytes::from(position_deletes(&vectors())?);
        assert_eq!(read_positions(b.clone())?, vectors());
        let batch = &read_parquet(b)?[0];
        assert_eq!(
            batch.column(0).as_ref(),
            &StringArray::from(vec!["a", "a", "z", "z", "z"]) as &dyn Array
        );
        assert_eq!(
            batch.column(1).as_ref(),
            &Int64Array::from(vec![0, 1 << 35, 1, 3, 5]) as &dyn Array
        );
        Ok(())
    }
}

#[test]
fn puffin_footer_must_prove_unique_uncompressed_ranges() -> Result<()> {
    let original = write_puffin(
        &[
            ("p".into(), [0].into_iter().collect()),
            ("q".into(), [1].into_iter().collect()),
        ]
        .into(),
    )?;
    let n = original.len();
    let start = n
        - 12
        - u32::from_le_bytes(
            <[u8; 4]>::try_from(&original[n - 12..n - 8])
                .or_raise(|| IcebergError::new("invalid fixed-width field"))?,
        ) as usize;
    for fault in 0..7 {
        let mut footer: serde_json::Value = serde_json::from_slice(&original[start..n - 12])
            .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))?;
        let blob = &mut footer["blobs"][1];
        match fault {
            0 => blob["properties"]["referenced-data-file"] = "p".into(),
            1 => blob["properties"] = serde_json::json!({}),
            2 => blob["offset"] = 0.into(),
            3 => blob["length"] = u64::MAX.into(),
            4 => blob["compression-codec"] = "zstd".into(),
            5 => blob["type"] = "unexpected".into(),
            _ => {}
        }
        let json = serde_json::to_vec(&footer)
            .or_raise(|| IcebergError::new("Iceberg JSON conversion failed"))?;
        let mut damaged = original[..start].to_vec();
        damaged.extend(&json);
        damaged.extend((json.len() as u32).to_le_bytes());
        damaged.extend(u32::from(fault == 6).to_le_bytes());
        damaged.extend(MAGIC);
        assert!(puffin_blobs(&damaged).is_err());
    }
    Ok(())
}

#[test]
fn position_field_ids_and_validity() -> Result<()> {
    let field = |id: i32, name: &str, dt| {
        Field::new(name, dt, true)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), id.to_string())]))
    };
    for (pos, path) in [
        (Some(4), Some("p")),
        (None, Some("p")),
        (Some(4), None),
        (Some(-1), Some("p")),
    ] {
        let schema = Schema::new(vec![
            field(2147483545, "renamed", DataType::Int64),
            field(2147483546, "other", DataType::Utf8),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int64Array::from(vec![pos])),
                Arc::new(StringArray::from(vec![path])),
            ],
        )
        .or_raise(|| IcebergError::new("Arrow operation failed"))?;
        let masks = read_positions(parquet(&batch)?.into());
        if pos == Some(4) && path.is_some() {
            assert!(masks?["p"].contains(4))
        } else {
            assert!(masks.is_err())
        }
    }
    Ok(())
}

#[test]
fn conflicting_page_header_type_and_dual_headers_rejected() -> Result<()> {
    use std::io::Cursor;
    use std::io::Seek;

    use parquet::basic::Encoding as PqEncoding;
    use parquet_format_safe::DataPageHeader;
    use parquet_format_safe::DataPageHeaderV2;
    use parquet_format_safe::Encoding;
    use parquet_format_safe::FileMetaData;
    use parquet_format_safe::PageHeader;
    use parquet_format_safe::PageType;
    use parquet_format_safe::thrift::protocol::TCompactInputProtocol;
    use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;

    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Binary, false)]));
    let arr = arrow_array::BinaryArray::from_iter_values([b"hello".as_slice(), b"world"]);
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr)])
        .or_raise(|| IcebergError::new("Arrow operation failed"))?;
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_statistics_enabled(parquet::file::properties::EnabledStatistics::None)
        .set_encoding(PqEncoding::PLAIN)
        .build();
    let mut base = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut base, schema, Some(props))
        .or_raise(|| IcebergError::new("Parquet operation failed"))?;
    writer
        .write(&batch)
        .or_raise(|| IcebergError::new("Parquet operation failed"))?;
    writer
        .close()
        .or_raise(|| IcebergError::new("Parquet operation failed"))?;

    // Parse footer and first page header.
    let footer_len = u32::from_le_bytes(
        <[u8; 4]>::try_from(&base[base.len() - 8..base.len() - 4])
            .or_raise(|| IcebergError::new("invalid fixed-width field"))?,
    ) as usize;
    let footer_start = base.len() - 8 - footer_len;
    let mut f_prot = TCompactInputProtocol::new(&base[footer_start..base.len() - 8], 1 << 20);
    let base_meta = FileMetaData::read_from_in_protocol(&mut f_prot)
        .or_raise(|| IcebergError::new("Thrift operation failed"))?;
    let col_meta = base_meta.row_groups[0].columns[0]
        .meta_data
        .as_ref()
        .unwrap();
    let page_start = col_meta.data_page_offset as usize;
    let mut cur = Cursor::new(&base[page_start..]);
    let mut p_prot = TCompactInputProtocol::new(&mut cur, 1 << 20);
    let orig_hdr = PageHeader::read_from_in_protocol(&mut p_prot)
        .or_raise(|| IcebergError::new("Thrift operation failed"))?;
    let orig_hdr_len = cur
        .stream_position()
        .or_raise(|| IcebergError::new("Iceberg I/O failed"))? as usize;
    let page_payload_end = page_start + orig_hdr_len + orig_hdr.compressed_page_size as usize;
    let page_payload = &base[page_start + orig_hdr_len..page_payload_end];

    let rebuild_with_header = |hdr: &PageHeader| -> Result<Vec<u8>> {
        let mut hdr_bytes = Vec::new();
        {
            let mut out_prot = TCompactOutputProtocol::new(&mut hdr_bytes);
            hdr.write_to_out_protocol(&mut out_prot)
                .or_raise(|| IcebergError::new("Thrift operation failed"))?;
        }
        let mut file = Vec::new();
        file.extend_from_slice(&base[..page_start]);
        file.extend_from_slice(&hdr_bytes);
        file.extend_from_slice(page_payload);
        let new_col_size = (hdr_bytes.len() + page_payload.len()) as i64;
        let mut meta = base_meta.clone();
        meta.row_groups[0].columns[0]
            .meta_data
            .as_mut()
            .unwrap()
            .total_compressed_size = new_col_size;
        let mut meta_bytes = Vec::new();
        {
            let mut out_prot = TCompactOutputProtocol::new(&mut meta_bytes);
            meta.write_to_out_protocol(&mut out_prot)
                .or_raise(|| IcebergError::new("Thrift operation failed"))?;
        }
        file.extend_from_slice(&meta_bytes);
        file.extend_from_slice(&(meta_bytes.len() as u32).to_le_bytes());
        file.extend_from_slice(b"PAR1");
        Ok(file)
    };

    // Case 1: Dual headers — V1 declares PLAIN while V2 declares DELTA_LENGTH_BYTE_ARRAY
    // with type_ = DATA_PAGE_V2. Must be rejected pre-decode.
    let mut dual = orig_hdr.clone();
    dual.type_ = PageType::DATA_PAGE_V2;
    dual.data_page_header = Some(DataPageHeader::new(
        2,
        Encoding::PLAIN,
        Encoding::RLE,
        Encoding::RLE,
        None,
    ));
    dual.data_page_header_v2 = Some(DataPageHeaderV2::new(
        2,
        0,
        2,
        Encoding::DELTA_LENGTH_BYTE_ARRAY,
        0,
        0,
        Some(false),
        None,
    ));
    let dual_bytes = Bytes::from(rebuild_with_header(&dual)?);
    let err = checked_batches(dual_bytes.clone(), Cursor::new(dual_bytes), 8 << 20).unwrap_err();
    assert!(
        err.to_string().contains("inconsistent page header"),
        "{err:#}"
    );

    // Case 2: Single header whose variant contradicts declared PageHeader.type_.
    let mut mismatched = orig_hdr;
    mismatched.type_ = PageType::DATA_PAGE_V2;
    mismatched.data_page_header_v2 = None;
    let mismatched_bytes = Bytes::from(rebuild_with_header(&mismatched)?);
    let err = checked_batches(
        mismatched_bytes.clone(),
        Cursor::new(mismatched_bytes),
        8 << 20,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("missing data page v2 header"),
        "{err:#}"
    );
    Ok(())
}
