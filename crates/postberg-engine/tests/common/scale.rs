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

use std::alloc::GlobalAlloc;
use std::alloc::Layout;
use std::alloc::System;
use std::cell::Cell;
use std::fs::File;

use parquet::arrow::ArrowWriter;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use postberg_pg::PgValue;

use super::*;

// Measure the synchronous rewrite worker only, excluding the producer,
// persistent index, coordinator and other test threads.
struct Meter;
thread_local! {
    static HEAP: Cell<Option<(isize,isize)>> = const { Cell::new(None) };
}
fn charge(bytes: isize) {
    HEAP.with(|c| {
        if let Some((live, peak)) = c.get() {
            c.set(Some((live + bytes, peak.max(live + bytes))));
        }
    });
}
pub(crate) fn measure_heap<T>(f: impl FnOnce() -> Result<T>) -> Result<(T, isize, isize)> {
    struct Reset(Option<(isize, isize)>);
    impl Drop for Reset {
        fn drop(&mut self) {
            HEAP.with(|c| c.set(self.0));
        }
    }
    let prev = HEAP.with(|c| c.replace(Some((0, 0))));
    let _reset = Reset(prev);
    let out = f()?;
    let (live, peak) = HEAP.with(|c| c.get()).unwrap_or((0, 0));
    Ok((out, live, peak))
}
#[global_allocator]
static ALLOC: Meter = Meter;
// SAFETY: Every allocation and free is forwarded unchanged to System.
// The thread-local counter performs no allocations.
unsafe impl GlobalAlloc for Meter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            charge(layout.size() as isize);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        charge(-(layout.size() as isize));
        unsafe { System.dealloc(p, layout) }
    }
}

#[test]
fn compressed_binary_rows_stay_within_class_o_heap() -> Result<()> {
    physical(1, 64, 512 << 10, true)
}

#[test]
fn dirty_512_mib_and_six_overlapping_100_mib_files() -> Result<()> {
    physical(1, 51200, 10486, false)?;
    physical(6, 10240, 10240, false)
}

fn physical(groups: usize, rows: usize, width: usize, compressed: bool) -> Result<()> {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let mut rel = relation();
    rel.columns[1].oid = 17;
    let mut c = Coordinator::open(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(rel.clone()),
        "slot",
        2,
    )?;
    c.configure_spill(dir.path(), 1 << 20)?;
    let mut state = c.state().successor();
    state.lsn = 10;
    let store = cat.store();
    let deleted = if groups == 1 && !compressed {
        rows * 3 / 10
    } else {
        0
    };
    for i in 0..groups {
        let name = format!("foreign-{i}.parquet");
        let path = format!("{}/{name}", store.root());
        let local = dir.path().join(name);
        let make = |n: usize| {
            vec![
                text(&format!("{:07}", n * groups + i)),
                PgValue::Bytes(vec![42; width]),
            ]
        };
        if compressed {
            let batch = rel.batch(&(0..rows).map(make).collect::<Vec<_>>())?;
            store.put(
                &path,
                sorted_parquet(&batch, &(0..rows).collect::<Vec<_>>())?,
            )?;
        } else {
            let props = WriterProperties::builder()
                .set_dictionary_enabled(false)
                .set_statistics_enabled(EnabledStatistics::None)
                .set_write_batch_size(32)
                .set_data_page_size_limit(256 << 10)
                .build();
            let mut writer = ArrowWriter::try_new(
                File::create(&local)?,
                rel.batch(&[make(0)])?.schema(),
                Some(props),
            )?;
            for start in (0..rows).step_by(32) {
                writer.write(&rel.batch(&(start..start + 32).map(make).collect::<Vec<_>>())?)?;
            }
            writer.close()?;
        }
        let size = local.metadata()?.len();
        if compressed {
            assert!(size < 1 << 20);
        } else {
            assert!(size >= if groups == 1 { 512 << 20 } else { 100 << 20 });
        }
        let mut f = file(path.clone(), rows as u64, size, state.sequence);
        f.snapshot = state.id;
        if deleted > 0 {
            let positions =
                position_deletes(&[(path.clone(), (0..deleted as u64).collect())].into())?;
            let delete = format!("{}/positions.parquet", store.root());
            f.delete = Some(DeleteFile {
                path: delete.clone(),
                count: deleted as u64,
                size: positions.len() as u64,
                offset: 0,
                length: 0,
                snapshot: state.id,
                sequence: 1,
                file_sequence_number: Some(1),
            });
            store.put(&delete, positions)?;
        }
        state.next_file += 1;
        state.files.insert(state.next_file, f);
        state.stats.insert(
            state.next_file,
            FileStats {
                tier: Tier::L2,
                min_pk: format!("{i:07}").into_bytes(),
                max_pk: format!("{:07}", (rows - 1) * groups + i).into_bytes(),
                deleted: deleted as u64,
                ..Default::default()
            },
        );
    }
    state.allocate(&cat.metadata()?)?;
    cat.commit(0, &state, "append")?;
    c.recover()?;
    let limits = CompactionLimits {
        memory: if groups == 1 { 8 << 20 } else { 64 << 20 },
        target: if compressed {
            state.files[&1].size - 1
        } else {
            256 << 20
        },
        ..Default::default()
    };
    c.configure_compaction(limits)?;
    let plan = c.plan()?;
    assert_eq!(plan.selection().composite, groups == 6);
    assert_eq!(
        plan.selection().class,
        if groups == 6 { Class::C } else { Class::O }
    );
    HEAP.set(Some((0, 0)));
    let result = plan.execute();
    let (_, peak) = HEAP.take().unwrap();
    eprintln!("{groups} x {rows} rows, {width} bytes each, peak Rust heap {peak}");
    let ready = result?;
    assert!((1..=limits.memory as isize).contains(&peak));
    assert_eq!(current(&cat.metadata()?), state.id);
    c.finish(ready, Crash::None)?;
    let meta = cat.metadata()?;
    assert_eq!(meta["last-sequence-number"], 2);
    let snap = target_snapshot(&meta, "main");
    let mut next = deleted;
    let mut added = 0;
    let mut removed = 0;
    for manifest in records(&*store, &snap["manifest-list"])? {
        if manifest["content"] != 0 {
            continue;
        }
        for entry in records(&*store, &manifest["manifest_path"])? {
            if entry["status"] == 2 {
                removed += 1;
                continue;
            }
            assert_eq!(entry["status"], 1);
            added += 1;
            let path = entry["data_file"]["file_path"].as_str().unwrap();
            for b in parquet_batches(store.get(path)?)? {
                let batch = b?;
                for j in 0..batch.num_rows() {
                    let actual = rel.row(&batch, j)?;
                    assert_eq!(actual[0], text(&format!("{next:07}")));
                    let PgValue::Bytes(bytes) = &actual[1] else {
                        panic!()
                    };
                    assert_eq!(bytes.len(), width);
                    assert_eq!((bytes[0], bytes[width - 1]), (42, 42));
                    next += 1;
                }
            }
        }
    }
    assert_eq!(next, rows * groups);
    assert_eq!(removed, groups);
    assert!(added > 1);
    Ok(())
}

#[test]
fn multi_container_dv_streams_and_rejects_corrupt_crc() -> Result<()> {
    use std::io::Seek;
    use std::io::SeekFrom;
    use std::io::Write;
    let mut mask = Roaring64Bitmap::new();
    for high in 0..96u64 {
        for low in 0..5000 {
            mask.insert((high << 16) + 2 * low);
        }
    }
    let bytes = write_puffin(&[("target".to_owned(), mask)].into())?;
    let mut file = tempfile::tempfile()?;
    file.write_all(&bytes)?;
    let blobs = spooled_blobs(&mut file, 8 << 20)?;
    let d = DeleteFile {
        count: 480000,
        offset: blobs[0].offset,
        length: blobs[0].length,
        size: bytes.len() as u64,
        snapshot: 1,
        sequence: 1,
        file_sequence_number: Some(1),
        path: "input.puffin".into(),
    };
    assert!(d.read_scratch()? + 6 * d.length > 8 << 20);
    HEAP.set(Some((0, 0)));
    let mut seen = 0;
    stream_vector(&mut file, &blobs, &d, "target", |pos| {
        assert_eq!(pos, ((seen / 5000) << 16) + 2 * (seen % 5000));
        seen += 1;
        Ok(())
    })?;
    let (_, peak) = HEAP.take().unwrap();
    assert_eq!(seen, 480000);
    assert!((1..128 << 10).contains(&peak));
    file.seek(SeekFrom::Start(32))?;
    file.write_all(&[bytes[32] ^ 1])?;
    assert!(stream_vector(&mut file, &blobs, &d, "target", |_| Ok(())).is_err());
    Ok(())
}

#[test]
fn delta_length_high_cardinality_respects_class_o_budget() -> Result<()> {
    use arrow_array::BinaryArray;
    use arrow_array::FixedSizeBinaryArray;
    use arrow_array::RecordBatch;
    use arrow_schema::DataType;
    use arrow_schema::Field;
    use arrow_schema::Schema;
    use parquet::basic::Encoding;
    use parquet::schema::types::ColumnPath;

    let write_binary = |path: &std::path::Path, rows: usize, encoding: Encoding| -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Binary, false)]));
        let props = WriterProperties::builder()
            .set_dictionary_enabled(matches!(
                encoding,
                Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
            ))
            .set_statistics_enabled(EnabledStatistics::None)
            .set_column_encoding(ColumnPath::from("v"), encoding)
            .set_data_page_size_limit(usize::MAX)
            .set_data_page_row_count_limit(rows)
            .set_max_row_group_row_count(Some(rows))
            .set_write_batch_size(65536)
            .build();
        let mut writer = ArrowWriter::try_new(File::create(path)?, schema.clone(), Some(props))?;
        let chunk = 65536usize;
        let mut left = rows;
        while left > 0 {
            let n = left.min(chunk);
            let arr = BinaryArray::from_iter_values(std::iter::repeat_n(&b""[..], n));
            writer.write(&RecordBatch::try_new(schema.clone(), vec![Arc::new(arr)])?)?;
            left -= n;
        }
        writer.close()?;
        Ok(())
    };

    let write_fixed_uuid =
        |path: &std::path::Path, rows: usize, encoding: Encoding| -> Result<()> {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "u",
                DataType::FixedSizeBinary(16),
                false,
            )]));
            let dict = matches!(
                encoding,
                Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
            );
            let mut builder = WriterProperties::builder()
                .set_dictionary_enabled(dict)
                .set_statistics_enabled(EnabledStatistics::None)
                .set_data_page_size_limit(usize::MAX)
                .set_data_page_row_count_limit(rows)
                .set_max_row_group_row_count(Some(rows))
                .set_write_batch_size(65536);
            if !dict {
                builder = builder.set_column_encoding(ColumnPath::from("u"), encoding);
            }
            let props = builder.build();
            let mut writer =
                ArrowWriter::try_new(File::create(path)?, schema.clone(), Some(props))?;
            let uuid = [0x42u8; 16];
            let chunk = 65536usize;
            let mut left = rows;
            while left > 0 {
                let n = left.min(chunk);
                let arr = FixedSizeBinaryArray::try_from_iter(std::iter::repeat_n(&uuid[..], n))?;
                writer.write(&RecordBatch::try_new(schema.clone(), vec![Arc::new(arr)])?)?;
                left -= n;
            }
            writer.close()?;
            Ok(())
        };

    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;

    // 1. High-cardinality DELTA_LENGTH_BYTE_ARRAY (3M rows) is rejected pre-decode without
    //    allocating its page-wide Vec<i32> length buffer.
    let oversized = dir.path().join("delta-3m.parquet");
    write_binary(&oversized, 3_000_000, Encoding::DELTA_LENGTH_BYTE_ARRAY)?;
    assert!(oversized.metadata()?.len() < 1 << 20);
    HEAP.set(Some((0, 0)));
    let rejected = admitted_batches(File::open(&oversized)?, 8 << 20);
    let (_, peak_reject) = HEAP.take().unwrap();
    assert!(rejected.is_err());
    assert!(
        peak_reject < (8 << 20) as isize,
        "unexpected heap peak on rejected 3M delta-length page: {peak_reject}"
    );

    // 2. Smaller-header DELTA_LENGTH_BYTE_ARRAY is also rejected because the decoder sizes its
    //    Vec<i32> from the encoded stream independent of the outer page header.
    let small_delta = dir.path().join("delta-200k.parquet");
    write_binary(&small_delta, 200_000, Encoding::DELTA_LENGTH_BYTE_ARRAY)?;
    HEAP.set(Some((0, 0)));
    let rejected_small = admitted_batches(File::open(&small_delta)?, 8 << 20);
    let (_, peak_small) = HEAP.take().unwrap();
    assert!(rejected_small.is_err());
    assert!(
        peak_small < (8 << 20) as isize,
        "unexpected heap peak on rejected 200k delta-length page: {peak_small}"
    );

    // 3. FIXED_LEN_BYTE_ARRAY(16) encoded with DELTA_BYTE_ARRAY (1.5M repeated UUIDs would allocate
    //    two 6 MB Vec<i32> arrays = 12 MB) is rejected pre-decode well within the 8 MiB worker
    //    ceiling.
    let fixed_delta = dir.path().join("fixed-uuid-delta-1_5m.parquet");
    write_fixed_uuid(&fixed_delta, 1_500_000, Encoding::DELTA_BYTE_ARRAY)?;
    assert!(fixed_delta.metadata()?.len() < 1 << 20);
    HEAP.set(Some((0, 0)));
    let rejected_fixed = admitted_batches(File::open(&fixed_delta)?, 8 << 20);
    let (_, peak_fixed) = HEAP.take().unwrap();
    assert!(rejected_fixed.is_err());
    assert!(
        peak_fixed < (8 << 20) as isize,
        "unexpected heap peak on rejected 1.5M fixed-len DELTA_BYTE_ARRAY page: {peak_fixed}"
    );

    // 4. Control: bounded RLE_DICTIONARY fixed-len UUIDs still admit and decode within the 8 MiB
    //    worker ceiling.
    let fixed_dict = dir.path().join("fixed-uuid-dict-200k.parquet");
    write_fixed_uuid(&fixed_dict, 200_000, Encoding::RLE_DICTIONARY)?;
    HEAP.set(Some((0, 0)));
    let reader = admitted_batches(File::open(&fixed_dict)?, 8 << 20)?;
    let mut seen = 0usize;
    for batch in reader {
        seen += batch?.num_rows();
    }
    let (_, peak_admit) = HEAP.take().unwrap();
    assert_eq!(seen, 200_000);
    assert!(
        (1..=(8 << 20) as isize).contains(&peak_admit),
        "unexpected heap peak on admitted dictionary fixed-len page: {peak_admit}"
    );
    Ok(())
}
