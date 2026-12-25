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

use std::sync::Arc;

use postberg_iceberg::DataFile;
use postberg_iceberg::DeleteFile;
use postberg_iceberg::FileStats;
use postberg_iceberg::HEALTH_DELETE_ROW_RATIO_PROP;
use postberg_iceberg::HEALTH_PUFFIN_DV_FILES_PROP;
use postberg_iceberg::HEALTH_SMALL_DATA_FILES_PROP;
use postberg_iceberg::HEALTH_UNCLUSTERED_BYTES_PROP;
use postberg_iceberg::IcebergCatalog;
use postberg_iceberg::LocalFsCatalog;
use postberg_iceberg::LocalStore;
use postberg_iceberg::S3CasCatalog;
use postberg_iceberg::SMALL_DATA_FILE_BYTES;
use postberg_iceberg::State;
use postberg_iceberg::Store;
use postberg_iceberg::Tier;
use postberg_iceberg::compute_physical_health;
use postberg_iceberg::matches_proposal;
use serde_json::json;

type TestResult<T = ()> = std::result::Result<T, exn::Exn>;

fn data_file(
    path: &str,
    count: u64,
    size: u64,
    snapshot: u64,
    delete: Option<DeleteFile>,
) -> DataFile {
    DataFile {
        path: path.to_owned(),
        count,
        size,
        first_row: None,
        snapshot,
        sequence: 1,
        file_sequence_number: None,
        lsn: 10,
        delete,
    }
}

fn dv(path: &str, count: u64, offset: usize, length: usize, snapshot: u64) -> DeleteFile {
    DeleteFile {
        path: path.to_owned(),
        count,
        size: 4096,
        offset,
        length,
        snapshot,
        sequence: 1,
        file_sequence_number: None,
    }
}

#[test]
fn physical_health_handles_small_files_distinct_dvs_ratio_and_l2_overlap_edges() {
    let empty = compute_physical_health(&State::default());
    assert_eq!(empty.delete_row_ratio_string(), "0.000000");
    assert_eq!(
        empty.small_data_files + empty.puffin_dv_files + empty.unclustered_bytes,
        0
    );

    let mut s = State::default();
    // 1: small (< 64 MiB), L0, shares Puffin A. 2: exact 64 MiB, L1, shares Puffin A.
    s.files.insert(
        1,
        data_file(
            "s3://b/t/data/1.parquet",
            300,
            SMALL_DATA_FILE_BYTES - 1,
            1,
            Some(dv("s3://b/t/data/dv-a.puffin", 100, 4, 64, 1)),
        ),
    );
    s.stats.insert(
        1,
        FileStats {
            tier: Tier::L0,
            deleted: 100,
            dv_count: 1,
            ..Default::default()
        },
    );
    s.files.insert(
        2,
        data_file(
            "s3://b/t/data/2.parquet",
            300,
            SMALL_DATA_FILE_BYTES,
            1,
            Some(dv("s3://b/t/data/dv-a.puffin", 50, 68, 64, 1)),
        ),
    );
    s.stats.insert(
        2,
        FileStats {
            tier: Tier::L1,
            deleted: 50,
            dv_count: 1,
            ..Default::default()
        },
    );
    // 3: L2 disjoint [1, 5] -> clustered; stats has dv_count=1 & deleted=0 -> trusts stats=0.
    s.files.insert(
        3,
        data_file(
            "s3://b/t/data/3.parquet",
            200,
            80 << 20,
            1,
            Some(dv("s3://b/t/data/pos-3.parquet", 25, 0, 0, 1)),
        ),
    );
    s.stats.insert(
        3,
        FileStats {
            tier: Tier::L2,
            min_pk: vec![1],
            max_pk: vec![5],
            deleted: 0,
            dv_count: 1,
            ..Default::default()
        },
    );
    // 4, 5, 6: L2 nested + touching 3-interval overlap [10,30], [12,15], [30,40] -> all
    // unclustered.
    s.files.insert(
        4,
        data_file(
            "s3://b/t/data/4.parquet",
            100,
            70 << 20,
            1,
            Some(dv("s3://b/t/data/dv-b.puffin", 50, 4, 64, 1)),
        ),
    );
    s.stats.insert(
        4,
        FileStats {
            tier: Tier::L2,
            min_pk: vec![10],
            max_pk: vec![30],
            deleted: 50,
            dv_count: 1,
            ..Default::default()
        },
    );
    s.files.insert(
        5,
        data_file("s3://b/t/data/5.parquet", 0, 65 << 20, 1, None),
    );
    s.stats.insert(
        5,
        FileStats {
            tier: Tier::L2,
            min_pk: vec![12],
            max_pk: vec![15],
            ..Default::default()
        },
    );
    s.files.insert(
        6,
        data_file(
            "s3://b/t/data/6.parquet",
            100,
            90 << 20,
            1,
            Some(dv("s3://b/t/data/pos-6a.parquet", 90, 0, 0, 1)),
        ),
    );
    s.additional_positions.insert(
        "s3://b/t/data/6.parquet".into(),
        vec![dv("s3://b/t/data/pos-6b.parquet", 50, 0, 0, 1)],
    );
    s.stats.insert(
        6,
        FileStats {
            tier: Tier::L2,
            min_pk: vec![30],
            max_pk: vec![40],
            ..Default::default()
        },
    );
    // 7: L2 inverted bounds (min_pk > max_pk) -> counted as unclustered.
    s.files.insert(
        7,
        data_file("s3://b/t/data/7.parquet", 500, 100 << 20, 1, None),
    );
    s.stats.insert(
        7,
        FileStats {
            tier: Tier::L2,
            min_pk: vec![9],
            max_pk: vec![2],
            ..Default::default()
        },
    );

    let health = compute_physical_health(&s);
    assert_eq!(health.small_data_files, 1);
    assert_eq!(health.puffin_dv_files, 2);
    // Deleted = 100 + 50 + 0 + 50 + 0 + min(90+50, 100) + 0 = 300 / 1500 = 0.200000.
    assert_eq!(health.delete_row_ratio_string(), "0.200000");
    let expected_unclustered = (SMALL_DATA_FILE_BYTES - 1)
        + SMALL_DATA_FILE_BYTES
        + (70 << 20)
        + (65 << 20)
        + (90 << 20)
        + (100 << 20);
    assert_eq!(health.unclustered_bytes, expected_unclustered);

    // Shared v2 position-delete fallback does not overcount N× across files referencing the same
    // object.
    let mut shared_v2 = State::default();
    for id in 1..=10u32 {
        shared_v2.files.insert(
            id,
            data_file(
                &format!("s3://b/t/data/{id}.parquet"),
                100,
                1 << 20,
                1,
                Some(dv("s3://b/t/data/shared-pos.parquet", 50, 0, 0, 1)),
            ),
        );
    }
    assert_eq!(
        compute_physical_health(&shared_v2).delete_row_ratio_string(),
        "0.050000"
    );

    // Exact half-up rounding: 1/3 -> 0.333333, 2/3 -> 0.666667, 100% -> 1.000000.
    for (del, expected) in [(1, "0.333333"), (2, "0.666667"), (5, "1.000000")] {
        let mut st = State::default();
        st.files.insert(
            1,
            data_file(
                "s3://b/t/data/a.parquet",
                3,
                100,
                1,
                Some(dv("s3://b/t/data/d.puffin", del, 4, 32, 1)),
            ),
        );
        assert_eq!(
            compute_physical_health(&st).delete_row_ratio_string(),
            expected
        );
    }
}

#[test]
fn snapshot_commits_emit_goose_health_watermarks_on_local_and_s3_cas_catalogs() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let schema = json!({
        "type": "struct",
        "schema-id": 0,
        "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}],
        "identifier-field-ids": [1]
    });

    let local = LocalFsCatalog::new(dir.path().join("local"))?;
    let mut s = State {
        version: 3,
        slot: "slot".into(),
        schema: schema.clone(),
        last_column: 1,
        ..Default::default()
    };
    local.prepare(&s)?;
    s = s.successor();
    s.lsn = 42;
    s.allocate(&local.metadata()?)?;
    local.commit(0, &s, "append")?;
    let local_meta = local.metadata()?;
    let local_snap = &local_meta["snapshots"][0];
    let mut tampered = local_snap.clone();
    tampered["summary"][HEALTH_SMALL_DATA_FILES_PROP] = json!("1");
    assert!(matches_proposal(local_snap, local_snap) && !matches_proposal(&tampered, local_snap));
    assert_eq!(local_snap["summary"][HEALTH_SMALL_DATA_FILES_PROP], "0");
    assert_eq!(local_snap["summary"][HEALTH_PUFFIN_DV_FILES_PROP], "0");
    assert_eq!(
        local_snap["summary"][HEALTH_DELETE_ROW_RATIO_PROP],
        "0.000000"
    );
    assert_eq!(local_snap["summary"][HEALTH_UNCLUSTERED_BYTES_PROP], "0");

    let wh_store = Arc::new(LocalStore::new(&dir.path().join("s3cas"))?);
    let wh_root = wh_store.root().to_owned();
    let s3cas = S3CasCatalog::from_stores(&wh_root, "public", "orders", wh_store, |loc| {
        let p = loc.strip_prefix("file://").expect("file:// location");
        Ok(Arc::new(LocalStore::new(std::path::Path::new(p))?))
    })?;
    let mut s2 = State {
        version: 3,
        slot: "slot".into(),
        schema,
        last_column: 1,
        ..Default::default()
    };
    s3cas.prepare(&s2)?;
    s2 = s2.successor();
    s2.lsn = 99;
    let tbl_root = s3cas.table_location().trim_end_matches('/');
    s2.files.insert(
        1,
        data_file(
            &format!("{tbl_root}/data/00001.parquet"),
            400,
            12 << 20,
            s2.id,
            Some(dv(
                &format!("{tbl_root}/data/00001.puffin"),
                100,
                4,
                64,
                s2.id,
            )),
        ),
    );
    s2.stats.insert(
        1,
        FileStats {
            tier: Tier::L0,
            deleted: 100,
            dv_count: 1,
            ..Default::default()
        },
    );
    s2.allocate(&s3cas.metadata()?)?;
    s3cas.commit(0, &s2, "append")?;
    let s3_meta = s3cas.metadata()?;
    let s3_summary = &s3_meta["snapshots"][0]["summary"];
    assert_eq!(s3_summary[HEALTH_SMALL_DATA_FILES_PROP], "1");
    assert_eq!(s3_summary[HEALTH_PUFFIN_DV_FILES_PROP], "1");
    assert_eq!(s3_summary[HEALTH_DELETE_ROW_RATIO_PROP], "0.250000");
    assert_eq!(
        s3_summary[HEALTH_UNCLUSTERED_BYTES_PROP],
        (12u64 << 20).to_string()
    );
    Ok(())
}
