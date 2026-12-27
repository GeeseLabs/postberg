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

mod common;
#[path = "common/scale.rs"]
mod scale;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use common::*;
use exn::ResultExt;
use postberg_engine::Class;
use postberg_engine::CompactionLimits;
use postberg_engine::Coordinator;
use postberg_engine::Crash;
use postberg_engine::EngineError;
use postberg_engine::candidates;
use postberg_engine::checkpoint::Checkpoint;
use postberg_engine::debt;
use postberg_iceberg::IcebergError;
use postberg_iceberg::*;
use postberg_index::EncodedPk;
use postberg_index::InMemoryPkIndex;
use postberg_index::LsmPkIndex;

type Result<T = ()> = std::result::Result<T, exn::Exn>;
type IcebergResult<T> = postberg_iceberg::Result<T>;
use postberg_index::PkIndex;
use serde_json::json;

fn file(path: String, count: u64, size: u64, seq: u64) -> DataFile {
    DataFile {
        path,
        count,
        size,
        first_row: None,
        snapshot: seq,
        sequence: seq,
        file_sequence_number: Some(seq),
        lsn: 10,
        delete: None,
    }
}

#[test]
fn exact_closed_interval_debt_and_whole_file_capacity() {
    let mut s = State::default();
    let limits = CompactionLimits::default();
    for i in 1..=8 {
        s.files
            .insert(i, file(i.to_string(), 100, 20 << 20, i as u64));
        s.stats.insert(i, FileStats::default());
    }
    let jobs = candidates(&s, limits);
    assert_eq!(jobs[0].inputs, (1..=6).collect());
    s.files.get_mut(&7).unwrap().size = 32 << 20;
    let jobs = candidates(&s, limits);
    assert!(jobs[0].promote);
    assert_eq!(jobs[0].inputs, [7].into());
    for i in 1..=6 {
        let st = s.stats.get_mut(&i).unwrap();
        st.tier = Tier::L2;
        st.min_pk = vec![if i == 6 { 5 } else { i as u8 }];
        st.max_pk = vec![if i == 1 { 5 } else { 9 }];
        s.files.get_mut(&i).unwrap().size = 100 << 20;
    }
    assert_eq!(debt(&s, limits).overlap, 15);
    assert!(
        candidates(&s, limits)
            .iter()
            .any(|c| c.class == Class::C && c.composite && c.inputs.len() == 6)
    );
    s.stats.get_mut(&6).unwrap().min_pk = vec![6];
    assert_eq!(debt(&s, limits).overlap, 14);
    s.stats.get_mut(&1).unwrap().deleted = 25;
    assert_eq!(debt(&s, limits).dead_bytes, 25 << 20);
    assert_eq!(candidates(&s, limits)[0].class, Class::B);
    s.stats.get_mut(&1).unwrap().deleted = 1;
    s.stats.get_mut(&1).unwrap().dv_count = 64;
    assert_eq!(candidates(&s, limits)[0].class, Class::B);
    s.files.get_mut(&1).unwrap().size = 512 << 20;
    for tier in [Tier::L0, Tier::L1, Tier::L2] {
        s.stats.get_mut(&1).unwrap().tier = tier;
        let jobs = candidates(&s, limits);
        assert_eq!(jobs[0].class, Class::O);
        assert_eq!(jobs[0].inputs, [1].into());
    }
}

// Independent Avro/Parquet physical-position oracle. No state.json,
// coordinator.live(), remap, or engine scan planner participates.
type Physical = BTreeMap<String, (String, u64, [i64; 2])>;
fn target_snapshot<'a>(meta: &'a serde_json::Value, name: &str) -> &'a serde_json::Value {
    let id = meta["refs"][name]["snapshot-id"]
        .as_u64()
        .or_else(|| {
            (name == "main")
                .then(|| meta["current-snapshot-id"].as_u64())
                .flatten()
        })
        .unwrap();
    let mut matches = meta["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|s| s["snapshot-id"] == id);
    let snap = matches.next().unwrap();
    assert!(matches.next().is_none());
    snap
}
fn oracle(cat: &LocalFsCatalog) -> Result<Physical> {
    use arrow_array::Array;
    use arrow_array::Int64Array;
    let meta = cat.metadata()?;
    let snap = target_snapshot(&meta, "main");
    let store = cat.store();
    let mut deletes = vec![];
    let mut files = vec![];
    for m in records(&*store, &snap["manifest-list"])? {
        let mut first = m["first_row_id"].as_i64();
        for entry in records(&*store, &m["manifest_path"])? {
            if entry["status"] == 2 {
                continue;
            }
            let f = &entry["data_file"];
            let path = f["file_path"].as_str().unwrap().to_owned();
            let seq = entry["sequence_number"]
                .as_i64()
                .or_else(|| m["sequence_number"].as_i64())
                .unwrap();
            let partition = (m["partition_spec_id"].clone(), f["partition"].clone());
            if f["content"] == 0 {
                let inherited = f["first_row_id"].as_i64().or(first);
                if f["first_row_id"].is_null() {
                    first = first.map(|n| n + f["record_count"].as_i64().unwrap());
                }
                files.push((path, inherited, seq, partition));
            } else {
                let target = f["referenced_data_file"].as_str().map(str::to_owned);
                let dv = f["file_format"] == "PUFFIN";
                let equality = f["content"] == 2;
                let masks = if equality {
                    Vectors::new()
                } else if dv {
                    let bytes = store.get(&path)?;
                    let offset = f["content_offset"].as_u64().unwrap() as usize;
                    let len = f["content_size_in_bytes"].as_u64().unwrap() as usize;
                    [(
                        target.clone().unwrap(),
                        read_vector(&bytes[offset..offset + len])?,
                    )]
                    .into()
                } else {
                    read_positions(store.get(&path)?)?
                };
                deletes.push((seq, partition, target, dv, equality, masks));
            }
        }
    }
    let mut live = BTreeMap::new();
    for (path, first, seq, partition) in files {
        let mut positions = Roaring64Bitmap::new();
        let mut vector = None;
        for (delete_seq, scope, target, dv, equality, masks) in &deletes {
            if *equality {
                let global = meta["partition-specs"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|s| s["spec-id"] == scope.0 && s["fields"] == json!([]));
                if !(seq >= *delete_seq || (!global && *scope != partition)) {
                    return Err(
                        exn::Exn::new(EngineError::new("applicable equality delete")).into(),
                    );
                }
            } else if seq <= *delete_seq
                && *scope == partition
                && target.as_ref().is_none_or(|t| t == &path)
                && let Some(mask) = masks.get(&path)
            {
                if *dv {
                    if vector.replace(mask).is_some() {
                        return Err(exn::Exn::new(EngineError::new("duplicate vector")).into());
                    }
                } else {
                    positions |= mask;
                }
            }
        }
        let mask = vector.unwrap_or(&positions);
        let mut p = 0;
        for batch in read_parquet(store.get(&path)?)? {
            for i in 0..batch.num_rows() {
                if !mask.contains(p) {
                    let row = relation().row(&batch, i)?;
                    let postberg_pg::PgValue::Text(pk) = &row[0] else {
                        panic!()
                    };
                    let mut lineage = [first.map_or(-1, |n| n + p as i64), seq];
                    for (n, id) in [2147483540, 2147483539].into_iter().enumerate() {
                        if let Some(a) = field_by_id(&batch, id)? {
                            let a = a.as_any().downcast_ref::<Int64Array>().unwrap();
                            if !a.is_null(i) {
                                lineage[n] = a.value(i);
                            }
                        }
                    }
                    if live
                        .insert(pk.clone(), (path.clone(), p, lineage))
                        .is_some()
                    {
                        return Err(
                            exn::Exn::new(EngineError::new("duplicate physical key")).into()
                        );
                    }
                }
                p += 1;
            }
        }
    }
    Ok(live)
}
fn foreign(cat: &LocalFsCatalog, mut next: State, op: &str) -> Result<()> {
    let meta = cat.metadata()?;
    let store = cat.store();
    next.allocate(&meta)?;
    let mut req = commit_request(&*store, &meta, current(&meta), &next, op)?;
    let snap = req["updates"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find_map(|u| u.get_mut("snapshot"))
        .unwrap();
    snap["summary"] = json!({"operation":op});
    Ok(cat.submit(&req)?)
}
fn binpack(cat: &LocalFsCatalog, s: &mut State, groups: &[Vec<String>]) -> Result<()> {
    stage_binpack(cat, s, groups)?;
    foreign(cat, s.clone(), "replace")
}

fn stage_binpack(cat: &LocalFsCatalog, s: &mut State, groups: &[Vec<String>]) -> Result<()> {
    s.files.clear();
    s.stats.clear();
    for group in groups {
        let rows = group.iter().map(|k| row(k)).collect::<Vec<_>>();
        let data = sorted_parquet(
            &relation().batch(&rows)?,
            &(0..rows.len()).collect::<Vec<_>>(),
        )?;
        let path = format!(
            "{}/data/{}.parquet",
            cat.store().root(),
            uuid::Uuid::new_v4()
        );
        let mut f = file(
            path.clone(),
            rows.len() as u64,
            data.len() as u64,
            s.sequence,
        );
        cat.store().put(&path, data)?;
        f.snapshot = s.id;
        s.next_file += 1;
        s.files.insert(s.next_file, f);
    }
    Ok(())
}
fn fixture(
    version: u8,
) -> Result<(
    tempfile::TempDir,
    Arc<LocalFsCatalog>,
    Arc<Checkpoint>,
    Coordinator,
)> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path().join("table"))?);
    let cp = Checkpoint::acquire_after_drain(Arc::new(MemoryStore::default()), &slot(), 1)?;
    cp.trust_external_replacements();
    let mut c = Coordinator::open_managed(
        cat.clone(),
        Arc::new(LsmPkIndex::open(dir.path().join("db"))?),
        Some(relation()),
        "slot",
        version,
        cp.clone(),
        binding(),
    )?;
    c.configure_spill(dir.path(), 1 << 20)?;
    Ok((dir, cat, cp, c))
}
#[test]
fn segments_binpack_delta_and_lost_nvme() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path().join("table"))?);
    let protected = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 1)?;
    cp.trust_external_replacements();
    let mut c = Coordinator::open_managed(
        cat.clone(),
        Arc::new(LsmPkIndex::open(dir.path().join("db"))?),
        Some(relation()),
        "slot",
        2,
        cp.clone(),
        binding(),
    )?;
    for (i, k) in ["10", "20", "30"].iter().enumerate() {
        c.insert(row(k))?;
        c.flush(10 + i as u64, Crash::None)?;
    }
    let anchor = cp.table("7:1").unwrap();
    let stale = c.plan()?.execute()?;
    let group = vec!["30".into(), "10".into(), "20".into()];
    let mut next = c.state().successor();
    binpack(&cat, &mut next, std::slice::from_ref(&group))?;
    binpack(&cat, &mut next.successor(), &[group])?;
    c.recover()?;
    assert!(!c.can_finish(&stale));
    c.discard_compaction(stale)?;
    let before = oracle(&cat)?;
    assert_eq!(before["30"].1, 0);
    let id = c.state().next_file;
    assert!(id > 3);
    let plan = c.plan()?;
    c.delete(&row("30"))?;
    c.insert(row("D"))?;
    c.flush(20, Crash::None)?;
    c.delete(&row("10"))?;
    c.flush(21, Crash::None)?;
    c.finish(plan.execute()?, Crash::None)?;
    let physical = oracle(&cat)?;
    assert_eq!(physical.keys().cloned().collect::<Vec<_>>(), ["20", "D"]);
    // The delta made the rewrite non-improving. Replan on the dirty parent.
    let plan = c.plan()?;
    c.finish(plan.execute()?, Crash::None)?;
    assert_eq!(oracle(&cat)?["20"].1, 0);
    let mut new = c.state().successor();
    binpack(&cat, &mut new, &[vec!["D".into(), "20".into()]])?;
    let verified = cp.verify_chain(&*cat, &anchor, dir.path())?;
    assert_eq!(verified.id, new.id);
    let mut wrong = anchor.clone();
    wrong.binding.target_ref = "other".into();
    assert!(cp.verify_chain(&*cat, &wrong, dir.path()).is_err());
    c.recover()?;
    let high = c.state().next_file;
    drop(c);
    drop(cp);
    // The adopted head is independently protected. All intermediate
    // snapshots can expire before the next owner rebuilds from scratch.
    let mut meta = cat.metadata()?;
    let head = current(&meta);
    meta["snapshots"]
        .as_array_mut()
        .unwrap()
        .retain(|s| s["snapshot-id"] == head);
    let path = dir.path().join(format!(
        "table/metadata/v{}.metadata.json",
        meta["last-sequence-number"]
    ));
    std::fs::write(path, serde_json::to_vec(&meta)?)?;
    let cp = Checkpoint::acquire_after_drain(protected, &slot(), 2)?;
    cp.trust_external_replacements();
    std::fs::remove_dir_all(dir.path().join("db"))?;
    let idx = Arc::new(LsmPkIndex::open(dir.path().join("db"))?);
    let mut c = Coordinator::open_managed(
        cat.clone(),
        idx.clone(),
        None,
        "slot",
        2,
        cp.clone(),
        binding(),
    )?;
    assert_eq!(c.state().next_file, high);
    let locations = idx.get_batch(
        7,
        &["D", "20", "10", "30"].map(|k| EncodedPk::default().utf8(k)),
    )?;
    assert_eq!(locations[0].unwrap().row_pos, 0);
    assert_eq!(locations[1].unwrap().row_pos, 1);
    assert_eq!(&locations[2..], &[None, None]);
    let mut lost = c.state().successor();
    binpack(&cat, &mut lost, &[vec!["20".into()]])?;
    assert!(c.recover().is_err());
    assert!(c.flush(30, Crash::None).is_err());
    Ok(())
}

#[test]
fn streaming_atomic_hot_range_and_oversized_rewrite() -> Result<()> {
    for composite in [false, true] {
        let (_dir, cat, _cp, mut c) = fixture(2)?;
        let groups = (0..if composite { 6 } else { 1 })
            .map(|i| {
                (0..350)
                    .rev()
                    .map(|n| {
                        format!(
                            "{:06}-{}",
                            n * 6 + i,
                            uuid::Uuid::from_u128((n * 6 + i) as u128 * 92831293)
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        for k in groups.iter().flatten() {
            c.insert(row(k))?;
        }
        c.flush(10, Crash::None)?;
        let mut next = c.state().successor();
        binpack(&cat, &mut next, &groups)?;
        c.recover()?;
        let min = c.state().files.values().map(|f| f.size).min().unwrap();
        let limits = CompactionLimits {
            memory: 4 << 20,
            target: if composite { min * 2 } else { min * 2 / 3 },
            ..Default::default()
        };
        c.configure_compaction(limits)?;
        let plan = c.plan()?;
        assert_eq!(plan.selection().composite, composite);
        assert_eq!(
            plan.selection().class,
            if composite { Class::C } else { Class::O }
        );
        let ready = plan.execute()?;
        assert_eq!(current(&cat.metadata()?), next.id);
        c.delete(&row(&groups[0][0]))?;
        c.insert(row("D"))?;
        c.flush(20, Crash::None)?;
        let before = debt(c.state(), limits);
        c.finish(ready, Crash::None)?;
        assert!(debt(c.state(), limits) < before);
        assert_eq!(c.state().sequence, next.sequence + 2);
        assert!(c.state().files.values().all(|f| f.size <= limits.target));
        let live = oracle(&cat)?;
        let mut keys = groups.iter().flatten().cloned().collect::<BTreeSet<_>>();
        keys.remove(&groups[0][0]);
        keys.insert("D".into());
        assert_eq!(live.keys().cloned().collect::<BTreeSet<_>>(), keys);
        assert!(c.state().files.len() >= 3);
    }
    Ok(())
}
#[test]
fn delete_only_rewrite_lost_mask_and_unauthorized_operations() -> Result<()> {
    for op in ["append", "overwrite", "delete", "replace"] {
        let (_dir, cat, cp, mut c) = fixture(3)?;
        for k in ["a", "b", "c"] {
            c.insert(row(k))?;
        }
        c.flush(10, Crash::None)?;
        c.delete(&row("b"))?;
        c.flush(20, Crash::None)?;
        let mut next = c.state().successor();
        let d = next.files.get_mut(&1).unwrap().delete.as_mut().unwrap();
        let bytes = cat.store().get(&d.path)?;
        d.path = format!("{}/data/copy.puffin", cat.store().root());
        d.snapshot = next.id;
        cat.store().put(&d.path, bytes.to_vec())?;
        foreign(&cat, next, "replace")?;
        c.recover()?;
        let prior = cp.table("7:1").unwrap();
        let mut bad = c.state().successor();
        if op == "replace" {
            bad.files.get_mut(&1).unwrap().delete = None;
        }
        foreign(&cat, bad, op)?;
        assert!(c.recover().is_err());
        assert_eq!(prior, cp.table("7:1").unwrap());
    }
    Ok(())
}

#[test]
fn sweep_preserves_initial_and_transferred_protections() -> Result<()> {
    let (_dir, cat, cp, mut c) = fixture(3)?;
    for key in ["a", "b", "c", "e", "f"] {
        c.insert(row(key))?;
    }
    c.flush(10, Crash::None)?;
    let b = cp.table("7:1").unwrap().binding;
    let store = cat.store();
    let data = format!("{}/data/", store.root());
    let foreign = format!("{data}{}-orphan.parquet", uuid::Uuid::new_v4());
    store.put(&foreign, vec![1])?;
    let before = store.list_prefix(&data)?;
    let discarded = c.plan()?.execute()?;
    c.discard_compaction(discarded)?;
    let orphan = store
        .list_prefix(&data)?
        .into_iter()
        .find(|p| !before.contains(p))
        .unwrap();
    let plan = c.plan()?.execute()?;
    let initial = store.list_prefix(&data)?;
    c.delete(&row("a"))?;
    c.insert(row("D"))?;
    let upload = c.freeze(20)?.execute(Crash::None)?;
    let owner = Retention::postberg(Exclusion::VerifiedCutover, true);
    let deleted = cp.sweep(&b, &*cat, owner, || {
        let reader = cp.reader(&b, &*cat, c.state().id)?;
        c.publish_uploaded(upload, Crash::None)?;
        c.finish(plan, Crash::None)?;
        cp.release_reader(reader)?;
        Ok(())
    })?;
    assert_eq!(deleted, std::slice::from_ref(&orphan));
    for p in initial {
        if p != orphan {
            store.get(&p)?;
        }
    }
    assert_eq!(
        oracle(&cat)?.keys().cloned().collect::<Vec<_>>(),
        ["D", "b", "c", "e", "f"]
    );
    assert!(cp.root().sweeping.is_none());
    let reopened = managed(
        cat.clone(),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    assert_eq!(reopened.state().id, c.state().id);
    // Clear any private rewrite that lost its debt advantage to CDC.
    cp.sweep(&b, &*cat, owner, || Ok(()))?;
    let staged = c.plan()?.execute()?;
    let staged_paths = store.list_prefix(&data)?;
    assert!(
        cp.sweep(&b, &*cat, owner, || c.discard_compaction(staged))?
            .is_empty()
    );
    assert_eq!(store.list_prefix(&data)?, staged_paths);
    assert_eq!(cp.sweep(&b, &*cat, owner, || Ok(()))?.len(), 1);
    Ok(())
}

#[test]
fn remaining_retention_is_strict_and_fixed_is_never_managed() -> Result<()> {
    let meta = json!({"last-sequence-number":6,"snapshots":[{"snapshot-id":9,"sequence-number":5,"timestamp-ms":0}]});
    let policy = |stage, keep| Retention::Catalog {
        max_snapshot_age_hours: 1,
        min_snapshots_to_keep: keep,
        min_commit_interval_ms: 1000,
        consumer_lifetime_ms: 1000,
        stage_to_outcome_ms: stage,
        post_to_outcome_ms: 100,
        orphan_window_ms: 5000,
    };
    assert!(policy(500, 2).acquire(&meta, 9, 3599000).is_err());
    policy(500, 2).acquire(&meta, 9, 3598999)?;
    policy(500, 4).acquire(&meta, 9, 3600000)?;
    assert!(policy(5000, 4).acquire(&meta, 9, 100).is_err());
    assert!(policy(500, 2).authorize_sweep().is_err());
    for version in [2, 3] {
        assert!(
            validate_managed_schema(
                &json!({"format-version":version,"fields":[{"type":"fixed[16]"}]})
            )
            .is_err()
        );
    }
    assert!(
        serde_json::from_value::<Retention>(
            json!({"retention_owner":"postberg","exclusion":"disabled"})
        )
        .is_err()
    );
    let s = MemoryStore::new("s3://bucket/table");
    for (i, name) in ["a//b", "a/b"].into_iter().enumerate() {
        let path = format!("{}/data/{name}.parquet", s.root());
        assert!(owned_path(s.root(), &path));
        s.put(&path, vec![i as u8])?;
    }
    assert_eq!(s.list_prefix("s3://bucket/table/data/")?.len(), 2);
    assert!(!owned_path(s.root(), "s3://bucket/table2/data/x"));
    Ok(())
}

#[test]
fn upgrade_shards_sequence_retry_and_mixed_delete_precedence() -> Result<()> {
    let (_dir, cat, _cp, mut c) = fixture(2)?;
    for i in 0..2 {
        for suffix in ["a", "b"] {
            c.insert(row(&format!("{i}{suffix}")))?;
        }
        c.flush(10 + i, Crash::None)?;
    }
    c.delete(&row("0a"))?;
    c.delete(&row("1b"))?;
    c.flush(20, Crash::None)?;
    let mut meta = cat.metadata()?;
    let store = cat.store();
    meta["format-version"] = json!(3);
    meta["next-row-id"] = json!(100);
    let prior = read_raw_table_state(&*store, &meta, "main")?.unwrap();
    let mut successor = prior.successor();
    for id in 3..=1030 {
        let mut f = prior.files[&2].clone();
        f.path = format!("{}/data/existing-{id}.parquet", store.root());
        f.delete = None;
        if id == 1030 {
            f.snapshot = successor.id;
        }
        successor.files.insert(id, f);
    }
    successor.allocate(&meta)?;
    assert_eq!(successor.files[&1].first_row, Some(100));
    // A concurrent branch has consumed a range but main did not move.
    meta["next-row-id"] = json!(500);
    meta["last-sequence-number"] = json!(7);
    assert!(commit_request(&*store, &meta, prior.id, &successor, "overwrite").is_err());
    successor.allocate(&meta)?;
    assert_eq!(successor.first_row, Some(500));
    assert_eq!(successor.files[&1030].sequence, 8);
    let request = commit_request(&*store, &meta, prior.id, &successor, "overwrite")?;
    let snap = &request["updates"][0]["snapshot"];
    assert_eq!(snap["added-rows"], 2060);
    let manifests = records(&*store, &snap["manifest-list"])?;
    assert_eq!(manifests[0]["first_row_id"], 500);
    assert_eq!(manifests[1]["first_row_id"], 2548);
    assert_eq!(manifests[2]["added_files_count"], 0);
    meta["next-row-id"] = json!(2560);
    let assigned = read_snapshot(&*store, &meta, snap)?;
    for id in 1..=1030 {
        assert_eq!(
            assigned.files[&id].first_row,
            Some(500 + 2 * u64::from(id - 1))
        );
    }
    assert_eq!(assigned.masks.len(), 2);
    let mut next = assigned.successor();
    let first = next.files.get_mut(&1).unwrap();
    let mask: Vectors = [(first.path.clone(), [1].into_iter().collect())].into();
    let bytes = write_puffin(&mask)?;
    let blob = puffin_blobs(&bytes)?.remove(0);
    let path = format!("{}/data/new.puffin", store.root());
    first.delete = Some(DeleteFile {
        path: path.clone(),
        size: bytes.len() as u64,
        offset: blob.offset,
        length: blob.length,
        count: 1,
        snapshot: next.id,
        sequence: 1,
        file_sequence_number: Some(8),
    });
    first.sequence = 1;
    store.put(&path, bytes)?;
    meta["last-sequence-number"] = json!(8);
    meta["current-snapshot-id"] = snap["snapshot-id"].clone();
    meta["refs"]["main"]["snapshot-id"] = snap["snapshot-id"].clone();
    meta["snapshots"].as_array_mut().unwrap().push(snap.clone());
    let request = commit_request(&*store, &meta, assigned.id, &next, "overwrite")?;
    let result = read_snapshot(&*store, &meta, &request["updates"][0]["snapshot"])?;
    assert_eq!(
        result.masks[&assigned.files[&1].path]
            .iter()
            .collect::<Vec<_>>(),
        [1]
    );
    assert_eq!(
        result.masks[&assigned.files[&2].path]
            .iter()
            .collect::<Vec<_>>(),
        [1]
    );
    next.files
        .get_mut(&2)
        .unwrap()
        .delete
        .as_mut()
        .unwrap()
        .snapshot = next.id;
    assert!(commit_request(&*store, &meta, assigned.id, &next, "overwrite").is_err());
    Ok(())
}
#[test]
fn pure_replace_preserves_lineage_then_fully_dead_has_no_outputs() -> Result<()> {
    let (_dir, cat, _cp, mut c) = fixture(3)?;
    for keys in [["b", "d"], ["a", "c"]] {
        for k in keys {
            c.insert(row(k))?;
        }
        c.flush(c.acknowledged() + 10, Crash::None)?;
    }
    let before = oracle(&cat)?;
    let ready = c.plan()?.execute()?;
    c.finish(ready, Crash::None)?;
    let after = oracle(&cat)?;
    assert_eq!(
        after.values().map(|v| v.2[0]).collect::<BTreeSet<_>>(),
        [0, 1, 2, 3].into()
    );
    for (i, (k, v)) in before.iter().enumerate() {
        assert_eq!(after[k].2, v.2);
        assert_eq!(after[k].1, i as u64);
        c.delete(&row(k))?;
    }
    c.flush(40, Crash::None)?;
    let plan = c.plan()?;
    assert_eq!(plan.selection().class, Class::B);
    c.finish(plan.execute()?, Crash::None)?;
    assert!(c.state().files.is_empty());
    assert!(oracle(&cat)?.is_empty());
    let meta = cat.metadata()?;
    let last = target_snapshot(&meta, "main");
    let manifests = records(&*cat.store(), &last["manifest-list"])?;
    assert_eq!(manifests.len(), 2);
    assert_eq!(
        manifests
            .iter()
            .map(|m| m["content"].as_u64().unwrap())
            .collect::<BTreeSet<_>>(),
        [0, 1].into()
    );
    for m in manifests {
        let entries = records(&*cat.store(), &m["manifest_path"])?;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["status"], 2);
        assert_eq!(entries[0]["snapshot_id"], last["snapshot-id"]);
        assert_eq!(m["deleted_files_count"], 1);
        assert_eq!(m["deleted_rows_count"], 4);
    }
    Ok(())
}
#[test]
fn duplicate_collision_missing_ancestor_and_rollback_fence() -> Result<()> {
    for mode in 0..3 {
        let (dir, cat, cp, mut c) = fixture(2)?;
        c.insert(row("a"))?;
        c.flush(10, Crash::None)?;
        c.insert(row("b"))?;
        c.flush(20, Crash::None)?;
        let anchor = cp.table("7:1").unwrap();
        if mode == 0 {
            binpack(
                &cat,
                &mut c.state().successor(),
                &[vec!["a".into(), "a".into()]],
            )?;
        } else if mode == 1 {
            let mut next = c.state().successor();
            next.files.get_mut(&1).unwrap().sequence = 7;
            foreign(&cat, next, "replace")?;
            let mut meta = cat.metadata()?;
            meta["snapshots"]
                .as_array_mut()
                .unwrap()
                .last_mut()
                .unwrap()["parent-snapshot-id"] = json!(123456);
            let hint =
                std::fs::read_to_string(dir.path().join("table/metadata/version-hint.text"))?;
            let path = dir
                .path()
                .join(format!("table/metadata/v{}.metadata.json", hint.trim()));
            assert!(path.exists(), "missing local metadata");
            std::fs::write(path, serde_json::to_vec(&meta)?)?;
        } else {
            std::fs::write(dir.path().join("table/metadata/version-hint.text"), "1")?;
        }
        assert!(c.recover().is_err());
        assert_eq!(cp.table("7:1").unwrap(), anchor);
    }
    Ok(())
}

#[test]
fn staged_cdc_retargets_replaced_file_before_dv_emission() -> Result<()> {
    let (_dir, cat, _cp, mut c) = fixture(2)?;
    for k in ["a", "b", "c"] {
        c.insert(row(k))?;
    }
    c.flush(10, Crash::None)?;
    let extra = (0..72).map(|i| format!("extra{i}")).collect::<Vec<_>>();
    for k in &extra {
        c.insert(row(k))?;
    }
    c.flush(11, Crash::None)?;
    let old = c.state().files[&1].path.clone();
    let ready = c.plan()?.execute()?;
    c.delete(&row("a"))?;
    c.insert(row("d"))?;
    let job = c.dispatch(20)?;
    let mut replacement = c.state().successor();
    let mut groups = vec![vec!["b".into(), "c".into(), "a".into()]];
    groups.extend(extra.iter().map(|k| vec![k.clone(), format!("dead-{k}")]));
    stage_binpack(&cat, &mut replacement, &groups)?;
    let primary = replacement.files.first_key_value().unwrap().1.path.clone();
    let masks = replacement
        .files
        .values()
        .skip(1)
        .map(|f| (f.path.clone(), [1].into_iter().collect()))
        .collect::<Vectors>();
    add_positions(&cat, &mut replacement, &masks)?;
    foreign(&cat, replacement, "replace")?;
    c.install(job.run()?)?;
    assert!(!c.can_finish(&ready));
    c.discard_compaction(ready)?;
    let raw = read_raw_table_state(&*cat.store(), &cat.metadata()?, "main")?.unwrap();
    assert!(!raw.masks.contains_key(&old));
    assert_eq!(raw.masks.len(), 73);
    assert_eq!(raw.masks[&primary].iter().collect::<Vec<_>>(), [2]);
    let mut keys = extra.into_iter().collect::<BTreeSet<_>>();
    keys.extend(["b".to_owned(), "c".into(), "d".into()]);
    assert_eq!(oracle(&cat)?.into_keys().collect::<BTreeSet<_>>(), keys);
    Ok(())
}

#[test]
fn admission_metadata_promotion_and_allocator_exhaustion() -> Result<()> {
    let (_dir, cat, cp, mut c) = fixture(3)?;
    c.insert(row("a"))?;
    c.flush(10, Crash::None)?;
    let original = c.state().files[&1].clone();
    let limits = CompactionLimits {
        target: original.size * 4,
        ..Default::default()
    };
    for memory in [1, 513 << 20] {
        assert!(
            c.configure_compaction(CompactionLimits { memory, ..limits })
                .is_err()
        );
    }
    c.configure_compaction(limits)?;
    let plan = c.plan()?;
    assert!(plan.selection().promote);
    assert!(c.plan().is_err());
    c.finish(plan.execute()?, Crash::None)?;
    assert_eq!(c.state().files[&1].path, original.path);
    assert_eq!(c.state().stats[&1].tier, Tier::L1);
    let cold = managed(cat.clone(), cp, Arc::new(InMemoryPkIndex::default()))?;
    assert_eq!(cold.state().stats[&1].tier, Tier::L1);
    let mut too_many = c.state().successor();
    too_many.files.get_mut(&1).unwrap().count = u64::from(u32::MAX) + 1;
    assert!(validate_capacity(&too_many).is_err());
    let mut outside = c.state().successor();
    outside.files.get_mut(&1).unwrap().path = format!("{}-other/data/a", cat.store().root());
    assert!(cat.commit(c.state().id, &outside, "replace").is_err());
    Ok(())
}

#[test]
fn masks_can_move_between_two_surviving_files() -> Result<()> {
    let (_dir, cat, _cp, mut c) = fixture(2)?;
    c.insert(row("x"))?;
    c.flush(10, Crash::None)?;
    c.insert(row("x"))?;
    c.flush(20, Crash::None)?;
    let mut next = c.state().successor();
    let mut delete = next.files.get_mut(&1).unwrap().delete.take().unwrap();
    let target = next.files[&2].path.clone();
    let positions = position_deletes(&[(target, [0].into_iter().collect())].into())?;
    delete.path = format!("{}/data/moved.parquet", cat.store().root());
    delete.size = positions.len() as u64;
    delete.snapshot = next.id;
    cat.store().put(&delete.path, positions)?;
    next.files.get_mut(&2).unwrap().delete = Some(delete);
    foreign(&cat, next, "replace")?;
    c.recover()?;
    assert_eq!(oracle(&cat)?["x"].0, c.state().files[&1].path);
    c.delete(&row("x"))?;
    c.flush(30, Crash::None)?;
    assert!(oracle(&cat)?.is_empty());
    Ok(())
}

fn owner() -> Retention {
    Retention::Postberg {
        exclusion: Exclusion::VerifiedCutover,
        list_delete_granted: true,
        min_snapshots_to_keep: Some(1),
        max_snapshot_age_hours: None,
        max_snapshot_age_ms: None,
    }
}

#[test]
fn external_uuid_replacement_commits_after_final_sweep_read() -> Result<()> {
    let (_dir, cat, cp, mut c) = fixture(2)?;
    c.insert(row("a"))?;
    c.flush(10, Crash::None)?;
    let b = cp.table("7:1").unwrap().binding;
    let mut replacement = c.state().successor();
    let f = replacement.files.get_mut(&1).unwrap();
    let store = cat.store();
    let bytes = store.get(&f.path)?;
    let path = format!(
        "{}/data/{}-00001.parquet",
        store.root(),
        uuid::Uuid::new_v4()
    );
    store.put(&path, bytes.to_vec())?;
    f.path = path.clone();
    f.snapshot = replacement.id;
    let mut replacement = Some(replacement);
    let deleted = cp.sweep_observed(&b, &*cat, owner(), |step| {
        if step == 5 {
            foreign(&cat, replacement.take().unwrap(), "replace")
                .map_err(|e| exn::Exn::new(EngineError::new(e.to_string())))?;
        }
        Ok(())
    })?;
    assert!(replacement.is_none());
    assert!(!deleted.contains(&path));
    assert_eq!(oracle(&cat)?["a"].0, path);
    Ok(())
}

#[test]
fn crash_at_each_sweep_step_requires_exact_drain_and_allows_restart() -> Result<()> {
    for stop in 1..=7 {
        let dir = tempfile::tempdir()?;
        let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
        let protected = Arc::new(MemoryStore::default());
        let cp = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 1)?;
        let mut c = managed(
            cat.clone(),
            cp.clone(),
            Arc::new(InMemoryPkIndex::default()),
        )?;
        c.insert(row("initial"))?;
        c.flush(10, Crash::None)?;
        let b = cp.table("7:1").unwrap().binding;
        let abandoned = c.plan()?.execute()?;
        c.discard_compaction(abandoned)?;
        c.insert(row("staged"))?;
        let mut upload = Some(c.freeze(20)?.execute(Crash::None)?);
        let store = cat.store();
        let data = format!("{}/data/postberg/", store.root());
        let staged = store.list_prefix(&data)?;
        assert_eq!(staged.len(), 3);
        let mut reached = 0;
        assert!(
            cp.sweep_observed(&b, &*cat, owner(), |step| {
                reached = step;
                if step == 3 {
                    c.publish_uploaded(upload.take().unwrap(), Crash::None)?;
                }
                exn::ensure!(step != stop, EngineError::new("crash"));
                Ok(())
            })
            .is_err()
        );
        assert_eq!(reached, stop);
        let remaining = store.list_prefix(&data)?;
        assert_eq!(remaining.len(), if stop < 6 { 3 } else { 2 });
        if stop >= 3 {
            assert!(oracle(&cat)?.contains_key("staged"));
        }
        drop(c);
        drop(cp);
        let token = Checkpoint::active_sweep(&*protected)?;
        assert_eq!(token.is_some(), stop < 7);
        if let Some(token) = token {
            assert!(Checkpoint::abandon_sweep_after_drain(&*protected, &slot(), "wrong").is_err());
            assert_eq!(
                Checkpoint::active_sweep(&*protected)?.as_ref(),
                Some(&token)
            );
            Checkpoint::abandon_sweep_after_drain(&*protected, &slot(), &token)?;
        }
        let cp = Checkpoint::acquire_after_drain(protected, &slot(), 2)?;
        let mut c = managed(
            cat.clone(),
            cp.clone(),
            Arc::new(InMemoryPkIndex::default()),
        )?;
        if stop < 3 {
            c.insert(row("staged"))?;
            c.flush(20, Crash::None)?;
        }
        cp.sweep(&b, &*cat, owner(), || Ok(()))?;
        assert_eq!(
            oracle(&cat)?.into_keys().collect::<Vec<_>>(),
            ["initial", "staged"]
        );
        assert!(cp.root().sweeping.is_none());
    }
    Ok(())
}

type BeforeSubmit = Box<dyn FnOnce(&LocalFsCatalog, &serde_json::Value) -> Result<()> + Send>;
struct Interleaved {
    cat: Arc<LocalFsCatalog>,
    before: std::sync::Mutex<Option<BeforeSubmit>>,
    posts: std::sync::Mutex<Vec<serde_json::Value>>,
}
impl Interleaved {
    fn new(cat: Arc<LocalFsCatalog>, hook: BeforeSubmit) -> Arc<Self> {
        Arc::new(Self {
            cat,
            before: std::sync::Mutex::new(Some(hook)),
            posts: Default::default(),
        })
    }
}
impl IcebergCatalog for Interleaved {
    fn store(&self) -> Arc<dyn Store> {
        self.cat.store()
    }
    fn retention(&self) -> Option<Retention> {
        self.cat.retention()
    }
    fn is_exclusive_local(&self) -> bool {
        self.cat.is_exclusive_local()
    }
    fn metadata(&self) -> IcebergResult<serde_json::Value> {
        self.cat.metadata()
    }
    fn prepare(&self, s: &State) -> IcebergResult<()> {
        self.cat.prepare(s)
    }
    fn load(&self) -> IcebergResult<Option<State>> {
        self.cat.load()
    }
    fn submit(&self, body: &serde_json::Value) -> IcebergResult<()> {
        self.posts.lock().unwrap().push(body.clone());
        let hook = self.before.lock().unwrap().take();
        if let Some(hook) = hook {
            hook(&self.cat, body).map_err(|e| exn::Exn::new(IcebergError::new(e.to_string())))?;
        }
        self.cat.submit(body)
    }
}
fn proposed(body: &serde_json::Value) -> &serde_json::Value {
    body["updates"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|u| u.get("snapshot"))
        .unwrap()
}
fn branch_commit(cat: &LocalFsCatalog, _: &serde_json::Value) -> Result<()> {
    let meta = cat.metadata()?;
    let head = current(&meta);
    let mut branch = read_raw_table_state(&*cat.store(), &meta, "main")?
        .unwrap()
        .successor();
    let store = cat.store();
    let data = sorted_parquet(&relation().batch(&[row("branch")])?, &[0])?;
    let path = format!("{}/data/branch.parquet", store.root());
    let mut added = file(path.clone(), 1, data.len() as u64, branch.sequence);
    added.snapshot = branch.id;
    store.put(&path, data)?;
    branch.next_file += 1;
    branch.files.insert(branch.next_file, added);
    branch.allocate(&meta)?;
    let mut req = commit_request(&*store, &meta, head, &branch, "append")?;
    for u in req["updates"].as_array_mut().unwrap() {
        if u["action"] == "set-snapshot-ref" {
            u["ref-name"] = json!("other");
        }
    }
    cat.submit(&req)?;
    let after = cat.metadata()?;
    assert_eq!(current(&after), head);
    assert_eq!(after["refs"]["other"]["snapshot-id"], branch.id);
    assert!(!oracle(cat)?.contains_key("branch"));
    Ok(())
}

#[test]
fn dispatch_reprepares_against_branch_allocation_and_reopens() -> Result<()> {
    let (_dir, cat, cp, mut c) = fixture(3)?;
    c.insert(row("base"))?;
    c.flush(10, Crash::None)?;
    let parent = c.state().id;
    drop(c);
    let interleaved = Interleaved::new(cat.clone(), Box::new(branch_commit));
    let mut c = managed(
        interleaved.clone(),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    c.insert(row("second"))?;
    let installed = c.dispatch(20)?.run()?;
    c.install(installed)?;
    let posts = interleaved.posts.lock().unwrap();
    assert_eq!(posts.len(), 2);
    let (old, new) = (proposed(&posts[0]), proposed(&posts[1]));
    assert_eq!(new["parent-snapshot-id"], parent);
    assert_ne!(new["manifest-list"], old["manifest-list"]);
    assert_ne!(
        new["summary"]["postberg.intent_id"],
        old["summary"]["postberg.intent_id"]
    );
    assert_eq!(
        (
            new["sequence-number"].as_u64(),
            new["first-row-id"].as_u64()
        ),
        (Some(3), Some(2))
    );
    for snap in [old, new] {
        let manifests = records(&*cat.store(), &snap["manifest-list"])?;
        assert_eq!(manifests.len(), 2);
        let retained_entries = records(&*cat.store(), &manifests[0]["manifest_path"])?;
        assert_eq!(retained_entries.len(), 1);
        assert_eq!(manifests[0]["first_row_id"], 0);
        assert_eq!(manifests[1]["existing_files_count"], 0);
        assert_eq!(manifests[1]["added_files_count"], 1);
        let added_entries = records(&*cat.store(), &manifests[1]["manifest_path"])?;
        assert_eq!(added_entries.len(), 1);
        assert_eq!(added_entries[0]["sequence_number"], snap["sequence-number"]);
        assert_eq!(manifests[1]["first_row_id"], snap["first-row-id"]);
    }
    assert_eq!(oracle(&cat)?["second"].2, [2, 3]);
    assert_eq!(oracle(&cat)?["base"].2, [0, 1]);
    let cold = managed(cat, cp, Arc::new(InMemoryPkIndex::default()))?;
    assert_eq!(cold.acknowledged(), 20);
    Ok(())
}

fn overwrite_metadata(dir: &tempfile::TempDir, meta: &serde_json::Value) -> Result<()> {
    let root = dir.path().join("table/metadata");
    let version = std::fs::read_to_string(root.join("version-hint.text"))?;
    std::fs::write(
        root.join(format!("v{}.metadata.json", version.trim())),
        serde_json::to_vec(meta)?,
    )?;
    Ok(())
}

#[test]
fn first_class_o_after_upgrade_reserves_legacy_ids_before_reordering() -> Result<()> {
    let (dir, cat, cp, mut c) = fixture(2)?;
    for k in 0..900 {
        c.insert(row(&format!("{k:06}-{}", uuid::Uuid::new_v4())))?;
    }
    c.flush(10, Crash::None)?;
    let size = c.state().files[&1].size;
    drop(c);
    let mut meta = cat.metadata()?;
    meta["format-version"] = json!(3);
    meta["next-row-id"] = json!(100);
    overwrite_metadata(&dir, &meta)?;
    let interleaved = Interleaved::new(cat.clone(), Box::new(branch_commit));
    let mut c = managed(
        interleaved.clone(),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    c.configure_compaction(CompactionLimits {
        target: size * 2 / 3,
        memory: 8 << 20,
        ..Default::default()
    })?;
    assert!(c.state().files[&1].first_row.is_none());
    let plan = c.plan_class(Some(Class::O))?;
    let upgraded = oracle(&cat)?;
    assert_eq!(upgraded.len(), 900);
    assert_eq!(upgraded.first_key_value().unwrap().1.2, [1001, 1]);
    c.finish(plan.execute()?, Crash::None)?;
    assert_eq!(interleaved.posts.lock().unwrap().len(), 3);
    let final_rows = oracle(&cat)?;
    assert_eq!(final_rows.len(), 900);
    for (key, (_, _, ids)) in upgraded {
        assert_eq!(final_rows[&key].2, ids);
    }
    assert!(c.state().files.len() > 1);
    assert_eq!(c.acknowledged(), 10);
    managed(cat, cp, Arc::new(InMemoryPkIndex::default()))?;
    Ok(())
}

#[test]
fn reader_registration_between_prepared_and_submit_is_fenced() -> Result<()> {
    let (dir, cat, cp, mut c) = fixture(3)?;
    for i in 1..=3 {
        c.insert(row(&i.to_string()))?;
        c.flush(i * 10, Crash::None)?;
    }
    let mut meta = cat.metadata()?;
    let id = meta["snapshots"][0]["snapshot-id"].as_u64().unwrap();
    meta["snapshots"][0]["summary"]["padding"] = json!("x".repeat(4 << 20));
    overwrite_metadata(&dir, &meta)?;
    drop(c);
    let gate = Arc::new(std::sync::Barrier::new(2));
    let inside = gate.clone();
    let wrapped = Interleaved::new(
        cat.clone(),
        Box::new(move |_, body| {
            inside.wait();
            inside.wait();
            if !body["updates"]
                .as_array()
                .unwrap()
                .iter()
                .any(|u| u["action"] == "remove-snapshots" && u["snapshot-ids"] == json!([id]))
            {
                return Err(exn::Exn::new(EngineError::new("missing expiration")).into());
            }
            Ok(())
        }),
    );
    let mut c = managed(wrapped, cp.clone(), Arc::new(InMemoryPkIndex::default()))?;
    c.insert(row("new"))?;
    let b = cp.table("7:1").unwrap().binding;
    let job = c.dispatch(40)?;
    let worker = std::thread::spawn(move || job.run());
    gate.wait();
    let result = cp.reader(&b, &*cat, id);
    gate.wait();
    c.install(worker.join().unwrap()?)?;
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("pending expiration")
    );
    assert!(
        !cat.metadata()?["snapshots"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["snapshot-id"] == id)
    );
    Ok(())
}

#[test]
fn delayed_post_and_orphan_expiration_never_replay_missing_files() -> Result<()> {
    for delayed in [false, true] {
        let dir = tempfile::tempdir()?;
        let cat = Arc::new(
            LocalFsCatalog::new(dir.path())?.governed(Some(Retention::Catalog {
                max_snapshot_age_hours: 2,
                min_snapshots_to_keep: 3,
                min_commit_interval_ms: 1000,
                consumer_lifetime_ms: 1000,
                stage_to_outcome_ms: 500,
                post_to_outcome_ms: 100,
                orphan_window_ms: 600,
            })),
        );
        let protected = Arc::new(MemoryStore::default());
        let cp = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 1)?;
        let wrapped = Interleaved::new(
            cat.clone(),
            Box::new(|_, _| Err(exn::Exn::new(EngineError::new("downstream timeout")).into())),
        );
        let mut c = managed(
            wrapped.clone(),
            cp.clone(),
            Arc::new(InMemoryPkIndex::default()),
        )?;
        c.insert(row("late"))?;
        assert!(
            c.flush(
                10,
                if delayed {
                    Crash::None
                } else {
                    Crash::BeforeCatalog
                }
            )
            .is_err()
        );
        let b = cp.table("7:1").unwrap().binding;
        let pending = cp.pending(&b)?.unwrap();
        assert_eq!(pending.protection_deadline_ms - pending.staged_at_ms, 500);
        drop(c);
        drop(cp);
        std::thread::sleep(std::time::Duration::from_millis(620));
        for path in &pending.staged_object_uris {
            cat.store().delete(path)?;
        }
        let cp = Checkpoint::acquire_after_drain(protected, &slot(), 2)?;
        assert!(
            managed(
                wrapped.clone(),
                cp.clone(),
                Arc::new(InMemoryPkIndex::default())
            )
            .is_err()
        );
        assert_eq!(wrapped.posts.lock().unwrap().len(), usize::from(delayed));
        assert!(cp.lease_pinned(&pending.intent_id));
        assert_eq!(current(&cat.metadata()?), 0);
        if delayed {
            // Model a gateway violating its deadline and delivering late.
            cat.submit(&pending.exact_replayable_commit_request)?;
            assert!(managed(wrapped, cp.clone(), Arc::new(InMemoryPkIndex::default())).is_err());
            assert!(cp.lease_pinned(&pending.intent_id));
        }
    }
    Ok(())
}

fn add_positions(cat: &LocalFsCatalog, s: &mut State, masks: &Vectors) -> Result<()> {
    let store = cat.store();
    let path = format!("{}/data/{}.parquet", store.root(), uuid::Uuid::new_v4());
    let data = position_deletes(masks)?;
    let d = DeleteFile {
        path: path.clone(),
        size: data.len() as u64,
        count: masks.values().map(|m| m.len()).sum(),
        offset: 0,
        length: 0,
        snapshot: s.id,
        sequence: s.sequence,
        file_sequence_number: Some(s.sequence),
    };
    store.put(&path, data)?;
    for f in s.files.values_mut().filter(|f| masks.contains_key(&f.path)) {
        if f.delete.is_none() {
            f.delete = Some(d.clone());
        } else {
            s.additional_positions
                .entry(f.path.clone())
                .or_default()
                .push(d.clone());
        }
    }
    Ok(())
}

#[test]
fn manual_clean_l2_and_sparse_shared_deletes_require_strict_progress() -> Result<()> {
    for shared in [false, true] {
        let (_dir, cat, _, mut c) = fixture(2)?;
        let live = (0..12).map(|n| format!("k{n:02}")).collect::<Vec<_>>();
        for k in &live {
            c.insert(row(k))?;
        }
        c.flush(10, Crash::None)?;
        binpack(
            &cat,
            &mut c.state().successor(),
            std::slice::from_ref(&live),
        )?;
        c.recover()?;
        let head = c.state().id;
        let ready = c.plan()?.execute()?;
        assert!(c.finish(ready, Crash::None).is_err());
        assert_eq!(current(&cat.metadata()?), head);
        let mut dirty = c.state().successor();
        let groups = live
            .chunks(if shared { 6 } else { 12 })
            .enumerate()
            .map(|(i, chunk)| {
                let mut keys = vec![format!("removed{i}")];
                keys.extend_from_slice(chunk);
                keys
            })
            .collect::<Vec<_>>();
        stage_binpack(&cat, &mut dirty, &groups)?;
        let masks = dirty
            .files
            .values()
            .map(|f| (f.path.clone(), [0].into_iter().collect()))
            .collect::<Vectors>();
        for _ in 0..64 {
            add_positions(&cat, &mut dirty, &masks)?;
        }
        foreign(&cat, dirty, "replace")?;
        c.recover()?;
        let head = c.state().id;
        let before = debt(c.state(), CompactionLimits::default());
        let plan = c.plan_class(Some(Class::B))?;
        assert_eq!(plan.selection().inputs.len(), if shared { 2 } else { 1 });
        let ready = plan.execute()?;
        c.finish(ready, Crash::None)?;
        assert_ne!(current(&cat.metadata()?), head);
        assert!(c.state().files.values().all(|f| f.delete.is_none()));
        assert!(c.state().additional_positions.is_empty());
        assert_eq!(debt(c.state(), CompactionLimits::default()), before);
        assert_eq!(oracle(&cat)?.into_keys().collect::<Vec<_>>(), live);
    }
    Ok(())
}

#[test]
fn surviving_shared_position_descriptor_remains_applicable_after_cdc() -> Result<()> {
    let (_dir, cat, cp, mut c) = fixture(2)?;
    for group in [["a", "b", "c"], ["d", "e", "f"]] {
        for key in group {
            c.insert(row(key))?;
        }
        c.flush(c.acknowledged() + 10, Crash::None)?;
    }
    for key in ["a", "d"] {
        c.delete(&row(key))?;
    }
    c.flush(30, Crash::None)?;
    let shared = c.state().files[&2].delete.as_ref().unwrap().path.clone();
    c.delete(&row("b"))?;
    c.flush(40, Crash::None)?;
    assert_eq!(c.state().files[&2].delete.as_ref().unwrap().path, shared);
    let cold = Coordinator::open_managed(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        None,
        "slot",
        2,
        cp,
        binding(),
    )?;
    assert_eq!(cold.state().stats[&1].deleted, 2);
    assert_eq!(
        oracle(&cat)?.into_keys().collect::<Vec<_>>(),
        ["c", "e", "f"]
    );
    Ok(())
}

#[test]
fn unschedulable_sparse_shared_deletes_are_excluded_for_other_maintenance() -> Result<()> {
    let (_dir, cat, _, mut c) = fixture(2)?;
    let mut live = Vec::new();
    for i in 0..17 {
        for j in 0..4 {
            let k = format!("f{i:02}_r{j}");
            c.insert(row(&k))?;
            live.push(k);
        }
    }
    c.flush(10, Crash::None)?;
    let mut dirty = c.state().successor();
    let groups = (0..17)
        .map(|i| {
            let mut keys = vec![format!("removed{i:02}")];
            for j in 0..4 {
                keys.push(format!("f{i:02}_r{j}"));
            }
            keys
        })
        .collect::<Vec<_>>();
    stage_binpack(&cat, &mut dirty, &groups)?;
    let masks = dirty
        .files
        .values()
        .map(|f| (f.path.clone(), [0].into_iter().collect()))
        .collect::<Vectors>();
    for _ in 0..64 {
        add_positions(&cat, &mut dirty, &masks)?;
    }
    foreign(&cat, dirty, "replace")?;
    c.recover()?;
    // 17 L2 files share all 64 sparse position deletes (> 16-file Class B bound),
    // so no bounded Class B rewrite can retire a descriptor.
    assert!(
        candidates(c.state(), CompactionLimits::default())
            .iter()
            .all(|s| s.class != Class::B)
    );
    // Add 8 small L0 flushes so feasible Class A maintenance can proceed.
    for i in 0..8 {
        let k = format!("z{i:02}");
        c.insert(row(&k))?;
        live.push(k);
        c.flush(20 + i as u64, Crash::None)?;
    }
    live.sort();
    let jobs = c.compactions();
    assert!(jobs.iter().all(|s| s.class != Class::B));
    assert!(jobs.iter().any(|s| s.class == Class::A));
    let ready = c.plan()?.execute()?;
    c.finish(ready, Crash::None)?;
    assert_eq!(oracle(&cat)?.into_keys().collect::<Vec<_>>(), live);
    Ok(())
}

#[test]
fn branch_allocation_and_external_main_replacement_fenced_restart() -> Result<()> {
    use postberg_engine::checkpoint::Outcome;
    use postberg_pg::SlotObservation;

    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let protected = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 1)?;
    cp.trust_external_replacements();
    let open_v2 =
        |catalog: Arc<dyn IcebergCatalog>, checkpoint: Arc<Checkpoint>| -> Result<Coordinator> {
            Ok(Coordinator::open_managed(
                catalog,
                Arc::new(InMemoryPkIndex::default()),
                Some(relation()),
                "slot",
                2,
                checkpoint,
                binding(),
            )?)
        };
    let mut c = open_v2(cat.clone(), cp.clone())?;
    for k in ["a", "b"] {
        c.insert(row(k))?;
    }
    c.flush(10, Crash::None)?;
    let s10_id = c.state().id;

    // 1. Another branch consumes sequence 2 while main stays at S10 (seq 1).
    branch_commit(&cat, &json!({}))?;
    assert_eq!(cat.metadata()?["last-sequence-number"], 2);
    assert_eq!(current(&cat.metadata()?), s10_id);

    // 2. Production PublicationJob prepares seq 3 against S10 while a trusted
    // external replacement wins main with seq 3 and parent S10.
    let external_state = c.state().clone();
    let race_cat = Interleaved::new(
        cat.clone(),
        Box::new(move |inner, _| {
            let mut next = external_state.successor();
            binpack(inner, &mut next, &[vec!["a".into(), "b".into()]])?;
            Ok(())
        }),
    );
    let mut racer = open_v2(race_cat.clone(), cp.clone())?;
    // Re-point racer at S10 before the external replacement occurs.
    racer.insert(row("c"))?;
    let job = racer.dispatch(20)?;
    assert!(job.run().is_err());
    let b = cp.table("7:1").unwrap().binding;
    assert!(cp.pending(&b)?.is_none());

    // 3. Reconcile, then repeat with Crash::BeforeCatalog + fenced restart.
    let mut c2 = open_v2(cat.clone(), cp.clone())?;
    let parent_id = c2.state().id;
    let parent_seq = c2.state().sequence;
    branch_commit(&cat, &json!({}))?;
    assert_eq!(cat.metadata()?["last-sequence-number"], parent_seq + 1);
    c2.insert(row("d"))?;
    assert!(c2.flush(30, Crash::BeforeCatalog).is_err());
    let pending = cp.pending(&b)?.expect("pending intent");
    drop(c2);
    drop(cp);

    // Trusted external replacement wins main with parent_seq + 2 and parent_id.
    let mut rep = read_raw_table_state(&*cat.store(), &cat.metadata()?, "main")?
        .unwrap()
        .successor();
    binpack(&cat, &mut rep, &[vec!["a".into(), "b".into()]])?;
    let meta = cat.metadata()?;
    assert_eq!(pending.classify(&meta), Outcome::Rejected);

    // Preserve Unknown for missing or inconsistent ancestry.
    let mut missing_parent = meta.clone();
    missing_parent["snapshots"]
        .as_array_mut()
        .unwrap()
        .retain(|s| s["snapshot-id"] != parent_id);
    assert_eq!(pending.classify(&missing_parent), Outcome::Unknown);

    let mut bad_seq = meta.clone();
    for s in bad_seq["snapshots"].as_array_mut().unwrap() {
        if s["snapshot-id"] == current(&meta) {
            s["sequence-number"] = json!(parent_seq);
        }
    }
    assert_eq!(pending.classify(&bad_seq), Outcome::Unknown);

    // Corrupted expected parent pointing back to the competing head creates a
    // retained cycle and must remain Unknown rather than retiring the intent.
    let mut cyclic_parent = meta.clone();
    let competing_id = current(&meta);
    for s in cyclic_parent["snapshots"].as_array_mut().unwrap() {
        if s["snapshot-id"] == parent_id {
            s["parent-snapshot-id"] = json!(competing_id);
        }
    }
    assert_eq!(pending.classify(&cyclic_parent), Outcome::Unknown);

    // Contradictory retained ancestor sequence number on expected parent must
    // also remain Unknown.
    let mut bad_ancestor_seq = meta.clone();
    for s in bad_ancestor_seq["snapshots"].as_array_mut().unwrap() {
        if s["snapshot-id"] == parent_id {
            s["parent-snapshot-id"] = json!(999_999);
        }
    }
    bad_ancestor_seq["snapshots"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "snapshot-id": 999_999,
            "sequence-number": parent_seq,
            "timestamp-ms": 1,
            "summary": {"operation": "append"},
            "manifest-list": "pruned"
        }));
    assert_eq!(pending.classify(&bad_ancestor_seq), Outcome::Unknown);

    // Legitimate pruned ancestor outside retained metadata still yields Rejected.
    let mut pruned_ancestor = meta.clone();
    for s in pruned_ancestor["snapshots"].as_array_mut().unwrap() {
        if s["snapshot-id"] == parent_id {
            s["parent-snapshot-id"] = json!(888_888);
        }
    }
    assert_eq!(pending.classify(&pruned_ancestor), Outcome::Rejected);

    // Fenced restart must not block on Unknown; recovery reconciles cleanly.
    let obs = SlotObservation {
        confirmed: 10,
        restart: Some(1),
        wal_status: Some("reserved".into()),
        invalidation_reason: None,
        safe_wal_size: None,
    };
    let cp2 = Checkpoint::acquire_fenced(protected, &slot(), 2, Some(&obs), |_| Ok(cat.clone()))?;
    cp2.trust_external_replacements();
    let recovered = open_v2(cat.clone(), cp2.clone())?;
    assert!(cp2.pending(&b)?.is_none());
    assert_eq!(recovered.state().id, current(&cat.metadata()?));
    assert_eq!(
        oracle(&cat)?.into_keys().collect::<Vec<_>>(),
        vec!["a", "b"]
    );
    Ok(())
}

#[test]
fn concurrent_toast_reads_reconciled_index_generation_atomically() -> Result<()> {
    use std::sync::mpsc;

    struct PauseAfterRebuild {
        inner: Arc<LocalFsCatalog>,
        index: Arc<dyn PkIndex>,
        target_snapshot: u64,
        paused: std::sync::atomic::AtomicBool,
        arrived: std::sync::Mutex<Option<mpsc::Sender<()>>>,
        release: std::sync::Mutex<Option<mpsc::Receiver<()>>>,
    }
    impl IcebergCatalog for PauseAfterRebuild {
        fn store(&self) -> Arc<dyn Store> {
            self.inner.store()
        }
        fn retention(&self) -> Option<Retention> {
            self.inner.retention()
        }
        fn is_exclusive_local(&self) -> bool {
            self.inner.is_exclusive_local()
        }
        fn metadata(&self) -> IcebergResult<serde_json::Value> {
            if self
                .index
                .cursor(7)
                .or_raise(|| IcebergError::new("cursor read failed"))?
                .snapshot
                == self.target_snapshot
                && !self.paused.swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                if let Some(tx) = self.arrived.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.release.lock().unwrap().take() {
                    let _ = rx.recv_timeout(std::time::Duration::from_secs(10));
                }
            }
            self.inner.metadata()
        }
        fn prepare(&self, s: &State) -> IcebergResult<()> {
            self.inner.prepare(s)
        }
        fn load(&self) -> IcebergResult<Option<State>> {
            self.inner.load()
        }
        fn submit(&self, body: &serde_json::Value) -> IcebergResult<()> {
            self.inner.submit(body)
        }
    }

    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let cp = Checkpoint::acquire_after_drain(Arc::new(MemoryStore::default()), &slot(), 1)?;
    cp.trust_external_replacements();
    let index: Arc<dyn PkIndex> = Arc::new(InMemoryPkIndex::default());
    let (arrived_tx, arrived_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();

    // Seed keys "a" and "b" in file 1 (v2 table for external file rewrite).
    let mut seed = Coordinator::open_managed(
        cat.clone(),
        index.clone(),
        Some(relation()),
        "slot",
        2,
        cp.clone(),
        binding(),
    )?;
    seed.insert(vec![text("a"), text("va-initial")])?;
    seed.insert(vec![text("b"), text("vb-toast-secret")])?;
    seed.flush(10, Crash::None)?;
    let old_snapshot = seed.state().id;
    let old_file_id = index.get_batch(7, &[EncodedPk::default().utf8("b")])?[0]
        .unwrap()
        .file_id;
    drop(seed);

    // Prepare external replacement moving untouched key "b" to a new file_id
    // (create multiple files so "b" lands in a distinct file_id > old_file_id).
    let mut replaced = read_raw_table_state(&*cat.store(), &cat.metadata()?, "main")?
        .unwrap()
        .successor();
    let rel = relation();
    let store = cat.store();
    replaced.files.clear();
    replaced.stats.clear();
    replaced.additional_positions.clear();
    replaced.next_file = 73;
    for (k, v) in [("a", "va-initial"), ("b", "vb-toast-secret")] {
        let rows = vec![vec![text(k), text(v)]];
        let batch = rel.batch(&rows)?;
        let bytes = sorted_parquet(&batch, &[0])?;
        let path = format!("{}/data/ext-{k}.parquet", store.root());
        let size = bytes.len() as u64;
        store.put(&path, bytes)?;
        replaced.next_file += 1;
        let id = replaced.next_file;
        let mut f = file(path, 1, size, replaced.sequence);
        f.snapshot = replaced.id;
        replaced.files.insert(id, f);
        replaced.stats.insert(
            id,
            FileStats {
                tier: Tier::L2,
                min_pk: EncodedPk::default().utf8(k).0,
                max_pk: EncodedPk::default().utf8(k).0,
                ..Default::default()
            },
        );
    }

    // Reopen coordinator at old_snapshot BEFORE committing external replacement.
    let wrapped = Arc::new(PauseAfterRebuild {
        inner: cat.clone(),
        index: index.clone(),
        target_snapshot: replaced.id,
        paused: std::sync::atomic::AtomicBool::new(false),
        arrived: std::sync::Mutex::new(Some(arrived_tx)),
        release: std::sync::Mutex::new(Some(release_rx)),
    });
    let mut c = Coordinator::open_managed(
        wrapped.clone(),
        index.clone(),
        Some(relation()),
        "slot",
        2,
        cp.clone(),
        binding(),
    )?;
    assert_eq!(c.state().id, old_snapshot);

    // Now commit external replacement so worker triggers reconciliation during dispatch.
    foreign(&cat, replaced, "replace")?;
    let ext_snapshot = current(&cat.metadata()?);

    // Sequencer updates ONLY key "a" and dispatches the publication worker.
    c.update(vec![text("a"), text("va-updated")], None, true)?;
    let job = c.dispatch(20)?;
    let worker = std::thread::spawn(move || job.run());

    // Wait until worker has switched the shared index to ext_snapshot (file 75 for "b")
    // while batch is still FrozenRows::Staged and sequencer still has old_snapshot (file 1).
    arrived_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("worker paused after index rebuild");
    assert_eq!(index.cursor(7)?.snapshot, ext_snapshot);
    assert_eq!(c.state().id, old_snapshot);
    let new_file_id = index.get_batch(7, &[EncodedPk::default().utf8("b")])?[0]
        .unwrap()
        .file_id;
    assert_ne!(new_file_id, old_file_id);
    assert!(!c.state().files.contains_key(&new_file_id));

    // Concurrent unchanged-TOAST update for untouched key "b" must resolve via the
    // reconciled dictionary view instead of failing with "missing indexed file".
    c.update(
        vec![text("b"), postberg_pg::PgValue::Unchanged],
        Some(&vec![text("b"), postberg_pg::PgValue::Unchanged]),
        true,
    )?;

    let _ = release_tx.send(());
    let installed = worker.join().unwrap()?;
    c.install(installed)?;
    c.flush(30, Crash::None)?;

    let live = c.live()?;
    assert_eq!(
        live[&EncodedPk::default().utf8("a")],
        vec![text("a"), text("va-updated")]
    );
    assert_eq!(
        live[&EncodedPk::default().utf8("b")],
        vec![text("b"), text("vb-toast-secret")]
    );
    assert_eq!(
        oracle(&cat)?.into_keys().collect::<Vec<_>>(),
        vec!["a", "b"]
    );
    Ok(())
}

#[test]
fn concurrent_external_reconciliation_admits_under_two_gib_ceiling() -> Result<()> {
    use std::sync::Barrier;

    // Isolate the 2 GiB process ledger from parallel tests in this binary.
    if std::env::var_os("POSTBERG_RECON_PRESSURE_CHILD").is_none() {
        let status = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "concurrent_external_reconciliation_admits_under_two_gib_ceiling",
                "--nocapture",
            ])
            .env("POSTBERG_RECON_PRESSURE_CHILD", "1")
            .status()?;
        assert!(status.success(), "reconciliation pressure child failed");
        return Ok(());
    }

    postberg_engine::set_process_credit_bytes(2 << 30)?;
    struct SyncFirstMetadata {
        inner: Arc<LocalFsCatalog>,
        barrier: Arc<Barrier>,
        armed: std::sync::atomic::AtomicBool,
    }
    impl IcebergCatalog for SyncFirstMetadata {
        fn store(&self) -> Arc<dyn Store> {
            self.inner.store()
        }
        fn retention(&self) -> Option<Retention> {
            self.inner.retention()
        }
        fn is_exclusive_local(&self) -> bool {
            self.inner.is_exclusive_local()
        }
        fn metadata(&self) -> IcebergResult<serde_json::Value> {
            if self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
                self.barrier.wait();
            }
            self.inner.metadata()
        }
        fn prepare(&self, s: &State) -> IcebergResult<()> {
            self.inner.prepare(s)
        }
        fn load(&self) -> IcebergResult<Option<State>> {
            self.inner.load()
        }
        fn submit(&self, body: &serde_json::Value) -> IcebergResult<()> {
            self.inner.submit(body)
        }
    }

    let barrier = Arc::new(Barrier::new(4));
    let mut dirs = Vec::new();
    let mut cats = Vec::new();
    let mut coords = Vec::new();
    let mut jobs = Vec::new();
    for i in 0..4usize {
        let dir = tempfile::tempdir()?;
        let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
        let cp = Checkpoint::acquire_after_drain(Arc::new(MemoryStore::default()), &slot(), 1)?;
        cp.trust_external_replacements();
        let wrapped = Arc::new(SyncFirstMetadata {
            inner: cat.clone(),
            barrier: barrier.clone(),
            armed: std::sync::atomic::AtomicBool::new(false),
        });
        let mut c = Coordinator::open_managed(
            wrapped.clone(),
            Arc::new(InMemoryPkIndex::default()),
            Some(relation()),
            "slot",
            2,
            cp.clone(),
            binding(),
        )?;
        c.insert(row(&format!("init-{i}")))?;
        c.flush(10, Crash::None)?;
        // Perform external replacement on tables 0 and 1 while all 4 v2 tables
        // concurrently hold ~368 MiB worker credits and enter commit_uploaded together.
        if i < 2 {
            let mut rep = c.state().successor();
            binpack(&cat, &mut rep, &[vec![format!("init-{i}")]])?;
        }
        c.insert(row(&format!("next-{i}")))?;
        wrapped
            .armed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let job = c.dispatch(20)?;
        dirs.push(dir);
        cats.push(cat);
        coords.push(c);
        jobs.push(job);
    }

    let handles = jobs
        .into_iter()
        .map(|job| std::thread::spawn(move || job.run()))
        .collect::<Vec<_>>();
    for (i, handle) in handles.into_iter().enumerate() {
        let installed = handle.join().unwrap()?;
        coords[i].install(installed)?;
        assert_eq!(
            oracle(&cats[i])?.into_keys().collect::<Vec<_>>(),
            vec![format!("init-{i}"), format!("next-{i}")]
        );
    }
    drop(coords);
    drop(cats);
    drop(dirs);

    // Phase 2: simulate tight ledger headroom (~400 MiB free) while an
    // external replacement reconciles against BOTH:
    //   (a) a masked predecessor with a >6 MiB (>18 MiB DeleteCache scratch)
    //       position-delete file, AND
    //   (b) a large sharded table directory (>1.1 MiB encoded, >17.6 MiB
    //       replacement decoded credits — exceeding the 16 MiB headroom above
    //       384 MiB RECOVERY_SCRATCH).
    // Transferring reconciled scratch into cp.adopt() and using disk-backed
    // masks must succeed with zero synchronous nested reservations.
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let cp = Checkpoint::acquire_after_drain(Arc::new(MemoryStore::default()), &slot(), 1)?;
    cp.trust_external_replacements();
    // Seed 64 sibling tables with ~18 KiB binding metadata each (>1.1 MiB
    // aggregate encoded sharded table directory -> >17.6 MiB decoded credits).
    let long_pad = "x".repeat(18 << 10);
    for idx in 100..164u32 {
        let mut sb = binding();
        sb.source_relation_incarnation.table_oid = idx;
        sb.destination_catalog_id = format!("cat-{idx}-{long_pad}");
        let mut srel = relation();
        srel.id = idx;
        let sdir = tempfile::tempdir()?;
        let scat = Arc::new(LocalFsCatalog::new(sdir.path())?);
        let _sc = Coordinator::open_managed(
            scat,
            Arc::new(InMemoryPkIndex::default()),
            Some(srel),
            "slot",
            2,
            cp.clone(),
            sb,
        )?;
    }
    let mut c = Coordinator::open_managed(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        2,
        cp,
        binding(),
    )?;
    c.insert(row("tight-a"))?;
    c.insert(row("tight-del"))?;
    c.flush(10, Crash::None)?;
    c.delete(&row("tight-del"))?;
    c.flush(15, Crash::None)?;
    // Replace file 1's delete descriptor with an equivalent >6 MiB (>18 MiB
    // DeleteCache scratch) shared position-delete object masking the same row 1.
    {
        use sha2::Digest;
        let mut s = c.state().successor();
        s.lsn = 15;
        let f1_path = s.files[&1].path.clone();
        let mut vectors: Vectors = [(f1_path, [1u64].into_iter().collect())].into();
        for i in 0..105_000u32 {
            let h = hex::encode(sha2::Sha256::digest(i.to_le_bytes()));
            let h2 = hex::encode(sha2::Sha256::digest((i + 1_000_000).to_le_bytes()));
            vectors.insert(
                format!("retired/{h}{h2}.parquet"),
                [0u64].into_iter().collect(),
            );
        }
        let d_bytes = position_deletes(&vectors)?;
        assert!(
            d_bytes.len() > 6 << 20,
            "expected >6 MiB position delete file, got {}",
            d_bytes.len()
        );
        let d_path = format!("{}/data/tight-large-del.parquet", cat.store().root());
        let d = DeleteFile {
            path: d_path.clone(),
            size: d_bytes.len() as u64,
            count: 105_001,
            offset: 0,
            length: 0,
            snapshot: s.id,
            sequence: s.sequence,
            file_sequence_number: Some(s.sequence),
        };
        cat.store().put(&d_path, d_bytes)?;
        s.files.get_mut(&1).unwrap().delete = Some(d);
        foreign(&cat, s, "replace")?;
        // Reconcile once without pressure so hot coordinator adopts the masked
        // anchor (clearing State.masks while keeping the >6 MiB delete descriptor).
        c.insert(row("tight-seed"))?;
        c.flush(18, Crash::None)?;
    }
    let mut rep = c.state().successor();
    binpack(
        &cat,
        &mut rep,
        &[vec!["tight-a".into(), "tight-seed".into()]],
    )?;
    // Leave one recovery allowance plus 16 MiB above the sharded checkpoint.
    let headroom = postberg_engine::memory_budget().recovery + (16 << 20);
    let pressure = postberg_engine::Credits::reserve(
        postberg_engine::Credits::available().saturating_sub(headroom),
    )?;
    c.insert(row("tight-b"))?;
    let installed = c.dispatch(20)?.run()?;
    c.install(installed)?;
    assert_eq!(
        oracle(&cat)?.into_keys().collect::<Vec<_>>(),
        vec!["tight-a", "tight-b", "tight-seed"]
    );
    drop(pressure);
    Ok(())
}

#[test]
fn incremental_recovery_detects_additional_shared_position_delete() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let index: Arc<dyn PkIndex> = Arc::new(InMemoryPkIndex::default());
    let mut c = Coordinator::open(cat.clone(), index.clone(), Some(relation()), "slot", 2)?;
    for k in ["a", "b", "c"] {
        c.insert(row(k))?;
    }
    c.flush(10, Crash::None)?;
    for k in ["d", "e", "f"] {
        c.insert(row(k))?;
    }
    c.flush(20, Crash::None)?;

    // Install shared position delete D1 with a path that sorts strictly before
    // any generated "dv-<uuid>.parquet" path.
    let mut s = c.state().successor();
    s.lsn = 25;
    let store = cat.store();
    let f1_path = s.files[&1].path.clone();
    let f2_path = s.files[&2].path.clone();
    let masks: Vectors = [
        (f1_path.clone(), [0u64].into_iter().collect()),
        (f2_path.clone(), [0u64].into_iter().collect()),
    ]
    .into();
    let d1_path = format!("{}/data/0000-shared.parquet", store.root());
    let d1_bytes = position_deletes(&masks)?;
    let d1 = DeleteFile {
        path: d1_path.clone(),
        size: d1_bytes.len() as u64,
        count: 2,
        offset: 0,
        length: 0,
        snapshot: s.id,
        sequence: s.sequence,
        file_sequence_number: Some(s.sequence),
    };
    store.put(&d1_path, d1_bytes)?;
    s.files.get_mut(&1).unwrap().delete = Some(d1.clone());
    s.files.get_mut(&2).unwrap().delete = Some(d1);
    s.allocate(&cat.metadata()?)?;
    cat.commit(c.state().id, &s, "overwrite")?;
    c.recover()?;
    assert!(index.get_batch(7, &[EncodedPk::default().utf8("b")])?[0].is_some());

    // Delete "b" in file 1; D2 sorts after D1, so D1 remains primary and D2 is
    // recorded in additional_positions. Crash after catalog before index update.
    c.delete(&row("b"))?;
    assert!(c.flush(30, Crash::AfterCatalog).is_err());
    assert!(index.get_batch(7, &[EncodedPk::default().utf8("b")])?[0].is_some());

    // Incremental recovery with the retained local index must inspect the full
    // applicable descriptor set (including additional_positions) and remove "b".
    c.recover()?;
    assert_eq!(c.state().files[&1].delete.as_ref().unwrap().path, d1_path);
    assert!(
        c.state()
            .additional_positions
            .get(&f1_path)
            .is_some_and(|extra| !extra.is_empty())
    );
    assert!(index.get_batch(7, &[EncodedPk::default().utf8("b")])?[0].is_none());
    assert_eq!(
        oracle(&cat)?.into_keys().collect::<Vec<_>>(),
        vec!["c", "e", "f"]
    );
    Ok(())
}

#[test]
fn physical_nullable_lineage_and_bidirectional_mixed_delete_oracle() -> Result<()> {
    use arrow_array::Int64Array;
    use arrow_array::RecordBatch;
    use arrow_schema::DataType;
    use arrow_schema::Field;
    use arrow_schema::Schema;

    // Part A: Physical nullable _row_id and _last_updated_sequence_number columns.
    let _dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(_dir.path().join("table"))?);
    let mut c = Coordinator::open(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        3,
    )?;
    c.insert(row("seed"))?;
    c.flush(5, Crash::None)?;
    let store = cat.store();
    let rel = relation();
    let base_batch = rel.batch(&[row("k0"), row("k1"), row("k2"), row("k3")])?;
    let mut fields = base_batch.schema().fields().to_vec();
    let mut cols = base_batch.columns().to_vec();
    fields.push(Arc::new(
        Field::new("_row_id", DataType::Int64, true).with_metadata(
            std::collections::HashMap::from([(
                "PARQUET:field_id".to_string(),
                "2147483540".to_string(),
            )]),
        ),
    ));
    cols.push(Arc::new(Int64Array::from(vec![
        Some(42),
        None,
        None,
        Some(77),
    ])));
    fields.push(Arc::new(
        Field::new("_last_updated_sequence_number", DataType::Int64, true).with_metadata(
            std::collections::HashMap::from([(
                "PARQUET:field_id".to_string(),
                "2147483539".to_string(),
            )]),
        ),
    ));
    cols.push(Arc::new(Int64Array::from(vec![
        None,
        Some(1),
        None,
        Some(0),
    ])));
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?;
    let bytes = sorted_parquet(&batch, &[0, 1, 2, 3])?;
    let path = format!("{}/data/mixed-lineage.parquet", store.root());
    let size = bytes.len() as u64;
    store.put(&path, bytes)?;

    let mut meta = cat.metadata()?;
    meta["next-row-id"] = json!(100);
    let mut s = c.state().successor();
    s.lsn = 10;
    s.files.clear();
    s.stats.clear();
    s.additional_positions.clear();
    s.next_file += 1;
    let id = s.next_file;
    let mut df = file(path, 4, size, s.sequence);
    df.snapshot = s.id;
    s.files.insert(id, df);
    s.stats.insert(
        id,
        FileStats {
            tier: Tier::L2,
            min_pk: EncodedPk::default().utf8("k0").0,
            max_pk: EncodedPk::default().utf8("k3").0,
            ..Default::default()
        },
    );
    s.allocate(&meta)?;
    let req = commit_request(&*store, &meta, current(&meta), &s, "overwrite")?;
    let snap = &req["updates"][0]["snapshot"];
    meta["last-sequence-number"] = snap["sequence-number"].clone();
    meta["next-row-id"] = json!(104);
    meta["current-snapshot-id"] = snap["snapshot-id"].clone();
    meta["refs"] = json!({"main": {"snapshot-id": snap["snapshot-id"], "type": "branch"}});
    meta["snapshots"].as_array_mut().unwrap().push(snap.clone());
    overwrite_metadata(&_dir, &meta)?;

    let expected = [
        ("k0", [42, 2]),
        ("k1", [101, 1]),
        ("k2", [102, 2]),
        ("k3", [77, 0]),
    ];
    let before = oracle(&cat)?;
    for (k, lin) in expected {
        assert_eq!(before[k].2, lin);
    }
    c.recover()?;
    c.configure_compaction(CompactionLimits {
        target: size - 1,
        ..Default::default()
    })?;
    let ready = c.plan()?.execute()?;
    c.finish(ready, Crash::None)?;
    let after = oracle(&cat)?;
    for (k, lin) in expected {
        assert_eq!(after[k].2, lin);
    }

    // Part B: Bidirectional mixed legacy position-delete vs Puffin DV precedence
    // verified through the independent physical oracle in BOTH manifest orders.
    for dv_first in [false, true] {
        let dir = tempfile::tempdir()?;
        let cat = Arc::new(LocalFsCatalog::new(dir.path().join("table"))?);
        let mut c = Coordinator::open(
            cat.clone(),
            Arc::new(InMemoryPkIndex::default()),
            Some(relation()),
            "slot",
            2,
        )?;
        c.insert(row("0a"))?;
        c.insert(row("0b"))?;
        c.flush(10, Crash::None)?;
        c.insert(row("1a"))?;
        c.insert(row("1b"))?;
        c.flush(20, Crash::None)?;
        // Legacy v2 position delete removes "0a" (pos 0 in file 1) and "1b" (pos 1 in file 2).
        c.delete(&row("0a"))?;
        c.delete(&row("1b"))?;
        c.flush(30, Crash::None)?;

        let store = cat.store();
        let mut meta = cat.metadata()?;
        let legacy_snap = target_snapshot(&meta, "main").clone();

        // Upgrade table to v3 and write a real Puffin DV on file 1 deleting ONLY pos 1 ("0b").
        meta["format-version"] = json!(3);
        meta["next-row-id"] = json!(200);
        let mut v3_state = read_raw_table_state(&*store, &meta, "main")?.unwrap();
        let f1_path = v3_state.files[&1].path.clone();
        let dv_mask: Vectors = [(f1_path.clone(), [1u64].into_iter().collect())].into();
        let dv_bytes = write_puffin(&dv_mask)?;
        let blob = puffin_blobs(&dv_bytes)?.remove(0);
        let dv_path = format!("{}/data/override.puffin", store.root());
        store.put(&dv_path, dv_bytes.clone())?;
        v3_state = v3_state.successor();
        v3_state.files.get_mut(&1).unwrap().delete = Some(DeleteFile {
            path: dv_path,
            size: dv_bytes.len() as u64,
            offset: blob.offset,
            length: blob.length,
            count: 1,
            snapshot: v3_state.id,
            sequence: v3_state.sequence,
            file_sequence_number: Some(v3_state.sequence),
        });
        v3_state.files.get_mut(&2).unwrap().delete = None;
        v3_state.allocate(&meta)?;
        let dv_req = commit_request(&*store, &meta, current(&meta), &v3_state, "overwrite")?;
        let dv_snap = dv_req["updates"][0]["snapshot"].clone();

        // Assemble a manifest list combining the v3 data manifests, legacy position-delete
        // manifest, and Puffin DV manifest in the requested order.
        let orig_list_bytes = store.get(dv_snap["manifest-list"].as_str().unwrap())?;
        let dv_reader = apache_avro::Reader::new(&orig_list_bytes[..])?;
        let list_schema = dv_reader.writer_schema().clone();
        let dv_records: Vec<apache_avro::types::Value> =
            dv_reader.collect::<std::result::Result<_, _>>()?;
        let legacy_list_bytes = store.get(legacy_snap["manifest-list"].as_str().unwrap())?;
        let legacy_records: Vec<apache_avro::types::Value> =
            apache_avro::Reader::new(&legacy_list_bytes[..])?
                .collect::<std::result::Result<_, _>>()?;
        let is_content = |val: &apache_avro::types::Value, want: i32| -> bool {
            let apache_avro::types::Value::Record(fields) = val else {
                return false;
            };
            fields.iter().any(|(k, v)| {
                k == "content" && matches!(v, apache_avro::types::Value::Int(n) if *n == want)
            })
        };
        let mut list_entries: Vec<apache_avro::types::Value> = dv_records
            .iter()
            .filter(|v| is_content(v, 0))
            .cloned()
            .collect();
        let dv_entry = dv_records
            .iter()
            .find(|v| is_content(v, 1))
            .unwrap()
            .clone();
        let mut legacy_pos_entry = legacy_records
            .iter()
            .find(|v| is_content(v, 1))
            .unwrap()
            .clone();
        if let apache_avro::types::Value::Record(ref mut fields) = legacy_pos_entry
            && !fields.iter().any(|(k, _)| k == "first_row_id")
        {
            fields.push((
                "first_row_id".to_owned(),
                apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null)),
            ));
        }
        if dv_first {
            list_entries.push(dv_entry);
            list_entries.push(legacy_pos_entry);
        } else {
            list_entries.push(legacy_pos_entry);
            list_entries.push(dv_entry);
        }
        let mut writer = apache_avro::Writer::new(&list_schema, Vec::new())?;
        for entry in list_entries {
            writer.append_value_ref(&entry)?;
        }
        let custom_list = writer.into_inner()?;
        let custom_list_path = format!(
            "{}/metadata/mixed-order-{}.avro",
            store.root(),
            usize::from(dv_first)
        );
        store.put(&custom_list_path, custom_list)?;

        let mut combined_snap = dv_snap.clone();
        combined_snap["manifest-list"] = json!(custom_list_path);
        let summary = combined_snap
            .as_object_mut()
            .unwrap()
            .get_mut("summary")
            .unwrap()
            .as_object_mut()
            .unwrap();
        summary.remove("postberg.state");
        summary.remove("postberg.manifest-list-sha256");
        meta["last-sequence-number"] = combined_snap["sequence-number"].clone();
        meta["next-row-id"] = json!(204);
        meta["current-snapshot-id"] = combined_snap["snapshot-id"].clone();
        meta["refs"] =
            json!({"main": {"snapshot-id": combined_snap["snapshot-id"], "type": "branch"}});
        meta["snapshots"]
            .as_array_mut()
            .unwrap()
            .push(combined_snap);
        overwrite_metadata(&dir, &meta)?;

        // Independent oracle and production reader must BOTH see:
        // - file 1: Puffin DV overrides legacy position delete -> "0a" live, "0b" deleted
        // - file 2: legacy position delete still applies -> "1a" live, "1b" deleted
        let expected_keys = vec!["0a".to_string(), "1a".to_string()];
        assert_eq!(oracle(&cat)?.into_keys().collect::<Vec<_>>(), expected_keys);
        let prod = Coordinator::open(
            cat.clone(),
            Arc::new(InMemoryPkIndex::default()),
            Some(relation()),
            "slot",
            3,
        )?;
        let prod_keys: Vec<String> = prod
            .live()?
            .into_values()
            .map(|r| match &r[0] {
                postberg_pg::PgValue::Text(s) => s.clone(),
                _ => panic!(),
            })
            .collect();
        assert_eq!(prod_keys, expected_keys);
    }
    Ok(())
}

#[test]
fn sparse_l1_multi_output_and_256_mib_cap_enforced() -> Result<()> {
    // Part A: Physical sparse L1 file with 64 delete descriptors, <25% deleted,
    // 256 MiB target, 64 MiB worker memory, and >12 MiB of surviving typed rows
    // compressed well below 4 MiB on disk. Writer flushes >=3 L1 files (at the
    // 4 MiB batch threshold); strict debt guard rejects with NoDebtProgress.
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let index: Arc<dyn PkIndex> = Arc::new(InMemoryPkIndex::default());
    let mut c = Coordinator::open(cat.clone(), index, Some(relation()), "slot", 2)?;
    c.insert(row("seed"))?;
    c.flush(5, Crash::None)?;

    let mut s = c.state().successor();
    s.lsn = 15;
    let store = cat.store();
    let rel = relation();
    let payload = "x".repeat(12 << 10);
    let rows: Vec<Vec<postberg_pg::PgValue>> = (0..1200u32)
        .map(|i| vec![text(&format!("k{i:04}")), text(&payload)])
        .collect();
    let batch = rel.batch(&rows)?;
    let keys: Vec<u32> = (0..1200u32).collect();
    let data_bytes = sorted_parquet(&batch, &keys)?;
    let f1_path = format!("{}/data/sparse-l1-single.parquet", store.root());
    let f1_size = data_bytes.len() as u64;
    store.put(&f1_path, data_bytes)?;
    s.files.clear();
    s.stats.clear();
    s.additional_positions.clear();
    let mut deletes = Vec::with_capacity(64);
    for i in 0..64u64 {
        let masks: Vectors = [(f1_path.clone(), [i].into_iter().collect())].into();
        let d_path = format!("{}/data/sparse-l1-del-{i:02}.parquet", store.root());
        let d_bytes = position_deletes(&masks)?;
        let d = DeleteFile {
            path: d_path.clone(),
            size: d_bytes.len() as u64,
            count: 1,
            offset: 0,
            length: 0,
            snapshot: s.id,
            sequence: s.sequence,
            file_sequence_number: Some(s.sequence),
        };
        store.put(&d_path, d_bytes)?;
        deletes.push(d);
    }
    s.files.insert(
        1,
        DataFile {
            path: f1_path.clone(),
            size: f1_size,
            count: 1200,
            first_row: None,
            snapshot: s.id,
            sequence: s.sequence,
            file_sequence_number: Some(s.sequence),
            lsn: 10,
            delete: Some(deletes[0].clone()),
        },
    );
    s.additional_positions
        .insert(f1_path.clone(), deletes[1..].to_vec());
    s.stats.insert(
        1,
        FileStats {
            tier: Tier::L1,
            deleted: 64,
            dv_count: 64,
            min_pk: EncodedPk::default().utf8("k0000").0,
            max_pk: EncodedPk::default().utf8("k1199").0,
            ..Default::default()
        },
    );
    s.next_file = 1;
    s.allocate(&cat.metadata()?)?;
    cat.commit(c.state().id, &s, "overwrite")?;
    c.recover()?;

    // Ensure the table's single file is L1 with 64 delete descriptors and <25% deleted.
    assert_eq!(c.state().files.len(), 1);
    c.configure_compaction(CompactionLimits {
        memory: 64 << 20,
        ..Default::default()
    })?;
    let ready = c.plan_class(Some(Class::B))?.execute()?;
    let err = c.finish(ready, Crash::None).unwrap_err();
    assert!(
        postberg_engine::find_error::<postberg_engine::NoDebtProgress>(&err).is_some(),
        "expected NoDebtProgress for multi-output sparse L1 rewrite, got: {err:?}"
    );

    // Part B: Planner excludes sparse L1 candidates whose surviving row count
    // provably exceeds a single memory/16 flush batch.
    let mut high_rows = State::default();
    let limits = CompactionLimits {
        memory: 64 << 20,
        ..Default::default()
    };
    let mut f = file("l1-high-rows.parquet".into(), 40_000, 512 << 10, 1);
    f.delete = Some(DeleteFile {
        path: "d0.parquet".into(),
        size: 1024,
        count: 64,
        offset: 0,
        length: 0,
        snapshot: 1,
        sequence: 1,
        file_sequence_number: Some(1),
    });
    high_rows.files.insert(1, f);
    high_rows.stats.insert(
        1,
        FileStats {
            tier: Tier::L1,
            deleted: 64,
            dv_count: 64,
            min_pk: b"a".to_vec(),
            max_pk: b"z".to_vec(),
            ..Default::default()
        },
    );
    assert!(
        !candidates(&high_rows, limits)
            .iter()
            .any(|j| j.class == Class::B),
        "planner must exclude sparse L1 file whose surviving rows exceed one batch"
    );

    // Part C: Planner enforces the 1 * target (256 MiB default) Class B input cap.
    let mut over_cap = State::default();
    let small_target = CompactionLimits {
        target: 64 << 10,
        memory: 64 << 20,
        l0_trigger: 8,
    };
    let shared = DeleteFile {
        path: "shared-cap.parquet".into(),
        size: 1024,
        count: 2,
        offset: 0,
        length: 0,
        snapshot: 1,
        sequence: 1,
        file_sequence_number: Some(1),
    };
    for id in [1u32, 2u32] {
        let mut f = file(format!("l2-{id}.parquet"), 100, 40 << 10, id as u64);
        f.delete = Some(shared.clone());
        over_cap.files.insert(id, f);
        over_cap.stats.insert(
            id,
            FileStats {
                tier: Tier::L2,
                deleted: 1,
                dv_count: 64,
                min_pk: vec![id as u8],
                max_pk: vec![id as u8],
                ..Default::default()
            },
        );
    }
    assert!(
        !candidates(&over_cap, small_target)
            .iter()
            .any(|j| j.class == Class::B),
        "planner must enforce Class B aggregate input cap of 1 * target"
    );
    Ok(())
}

#[test]
fn toast_resolution_succeeds_with_64_additional_position_deletes_before_compaction() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let index: Arc<dyn PkIndex> = Arc::new(InMemoryPkIndex::default());
    let mut c = Coordinator::open(cat.clone(), index, Some(relation()), "slot", 2)?;
    for i in 0..80u32 {
        c.insert(vec![
            text(&format!("k{i:02}")),
            text(&format!("toast-payload-{i:02}")),
        ])?;
    }
    c.flush(10, Crash::None)?;

    // Attach 64 distinct sparse position-delete objects with ~100-byte paths
    // (1 primary + 63 additional_positions) deleting rows 0..64.
    let mut s = c.state().successor();
    s.lsn = 15;
    let store = cat.store();
    let f1_path = s.files[&1].path.clone();
    let pad = "p".repeat(64);
    let mut deletes = Vec::with_capacity(64);
    for i in 0..64u64 {
        let masks: Vectors = [(f1_path.clone(), [i].into_iter().collect())].into();
        let d_path = format!("{}/data/sparse-toast-{i:02}-{pad}.parquet", store.root());
        let d_bytes = position_deletes(&masks)?;
        let d = DeleteFile {
            path: d_path.clone(),
            size: d_bytes.len() as u64,
            count: 1,
            offset: 0,
            length: 0,
            snapshot: s.id,
            sequence: s.sequence,
            file_sequence_number: Some(s.sequence),
        };
        store.put(&d_path, d_bytes)?;
        deletes.push(d);
    }
    s.files.get_mut(&1).unwrap().delete = Some(deletes[0].clone());
    s.additional_positions
        .insert(f1_path, deletes[1..].to_vec());
    s.allocate(&cat.metadata()?)?;
    cat.commit(c.state().id, &s, "overwrite")?;
    c.recover()?;
    assert_eq!(
        c.state()
            .additional_positions
            .values()
            .map(Vec::len)
            .sum::<usize>(),
        63
    );

    // Before compaction, an unchanged-TOAST update on a live row (k70) must
    // account for all 64 delete objects and succeed without exhausting budget.
    c.update(
        vec![text("k70"), postberg_pg::PgValue::Unchanged],
        None,
        false,
    )?;
    c.flush(20, Crash::None)?;
    let rows = oracle(&cat)?;
    assert_eq!(rows.len(), 16);
    assert!(rows.contains_key("k70"));
    assert!(!rows.contains_key("k63"));
    let live = c.live()?;
    assert_eq!(
        live[&EncodedPk::default().utf8("k70")][1],
        text("toast-payload-70")
    );
    Ok(())
}

#[test]
fn non_subset_repair_fallback_streams_past_32_mib_incremental_limit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path().join("table"))?);
    let index: Arc<dyn PkIndex> = Arc::new(LsmPkIndex::open(dir.path().join("index"))?);
    let mut c = Coordinator::open(cat.clone(), index.clone(), Some(relation()), "slot", 2)?;
    c.insert(row("seed"))?;
    c.flush(5, Crash::None)?;

    // Build a single 34,000-row file (< 65,536 incremental threshold) with
    // 1 KiB encoded text PKs: a full Vec<IndexOp> requires ~39 MiB (> 32 MiB
    // incremental repair limit), while streaming rebuild handles it cleanly.
    let suffix = "k".repeat(1018);
    let rows_count = 34_000u32;
    let rel = relation();
    let rows: Vec<Vec<postberg_pg::PgValue>> = (0..rows_count)
        .map(|i| vec![text(&format!("{i:05}-{suffix}")), text("v")])
        .collect();
    let batch = rel.batch(&rows)?;
    let keys: Vec<u32> = (0..rows_count).collect();
    let data_bytes = sorted_parquet(&batch, &keys)?;
    let store = cat.store();
    let f1_path = format!("{}/data/non-subset-34k.parquet", store.root());
    let f1_size = data_bytes.len() as u64;
    store.put(&f1_path, data_bytes)?;

    // Commit snapshot S2 with row 0 deleted so the retained local index sits
    // at S2 with a non-empty delete mask on file 1.
    let mut s2 = c.state().successor();
    s2.lsn = 15;
    s2.files.clear();
    s2.stats.clear();
    s2.additional_positions.clear();
    let del_masks: Vectors = [(f1_path.clone(), [0u64].into_iter().collect())].into();
    let del_path = format!("{}/data/non-subset-del.parquet", store.root());
    let del_bytes = position_deletes(&del_masks)?;
    let del = DeleteFile {
        path: del_path.clone(),
        size: del_bytes.len() as u64,
        count: 1,
        offset: 0,
        length: 0,
        snapshot: s2.id,
        sequence: s2.sequence,
        file_sequence_number: Some(s2.sequence),
    };
    store.put(&del_path, del_bytes)?;
    s2.files.insert(
        1,
        DataFile {
            path: f1_path.clone(),
            size: f1_size,
            count: u64::from(rows_count),
            first_row: None,
            snapshot: s2.id,
            sequence: s2.sequence,
            file_sequence_number: Some(s2.sequence),
            lsn: 10,
            delete: Some(del),
        },
    );
    s2.next_file = 1;
    s2.allocate(&cat.metadata()?)?;
    cat.commit(c.state().id, &s2, "overwrite")?;
    c.recover()?;
    let key0 = format!("00000-{suffix}");
    assert!(index.get_batch(7, &[EncodedPk::default().utf8(&key0)])?[0].is_none());

    // Advance catalog head to S3 removing the delete mask (non-subset of old
    // mask) while keeping file_id=1 so Coordinator::open enters repair().
    let mut s3 = c.state().successor();
    s3.lsn = 25;
    s3.files.get_mut(&1).unwrap().delete = None;
    s3.additional_positions.clear();
    if let Some(st) = s3.stats.get_mut(&1) {
        st.deleted = 0;
        st.dv_count = 0;
    }
    s3.allocate(&cat.metadata()?)?;
    cat.commit(c.state().id, &s3, "overwrite")?;
    drop(c);

    // Reopening with the retained local index must hit RepairPlan::RebuildRequired
    // and succeed via streaming rebuild rather than failing the 32 MiB cap.
    let reopened = Coordinator::open(cat, index.clone(), Some(relation()), "slot", 2)?;
    assert_eq!(reopened.state().files[&1].count, u64::from(rows_count));
    assert!(index.get_batch(7, &[EncodedPk::default().utf8(&key0)])?[0].is_some());
    assert!(
        index.get_batch(7, &[EncodedPk::default().utf8(&format!("33999-{suffix}"))])?[0].is_some()
    );
    Ok(())
}

#[test]
fn hot_publication_reconciles_mask_transfer_symmetrically() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let cp = Checkpoint::acquire_after_drain(Arc::new(MemoryStore::default()), &slot(), 1)?;
    cp.trust_external_replacements();
    let mut c = Coordinator::open_managed(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        2,
        cp,
        binding(),
    )?;
    c.insert(row("x"))?;
    c.flush(10, Crash::None)?;
    c.insert(row("x"))?;
    c.flush(20, Crash::None)?;
    // Hot coordinator cleared State.masks, while File 1 carries a delete
    // descriptor masking key "x" and File 2 is live.
    assert!(c.state().masks.is_empty());

    let mut next = c.state().successor();
    let mut delete = next.files.get_mut(&1).unwrap().delete.take().unwrap();
    let target = next.files[&2].path.clone();
    let positions = position_deletes(&[(target, [0].into_iter().collect())].into())?;
    delete.path = format!("{}/data/hot-moved.parquet", cat.store().root());
    delete.size = positions.len() as u64;
    delete.snapshot = next.id;
    cat.store().put(&delete.path, positions)?;
    next.files.get_mut(&2).unwrap().delete = Some(delete);
    foreign(&cat, next, "replace")?;

    // Hot dispatch().run() must compute effective masks symmetrically on both
    // sides so File 1 and File 2 are both classified as affected.
    c.insert(row("y"))?;
    let installed = c.dispatch(30)?.run()?;
    c.install(installed)?;
    let live = oracle(&cat)?;
    assert_eq!(live.keys().cloned().collect::<Vec<_>>(), vec!["x", "y"]);
    assert_eq!(live["x"].0, c.state().files[&1].path);
    Ok(())
}

#[test]
fn sparse_shared_l2_multi_output_consolidates_past_four_batches() -> Result<()> {
    // Part A: Two disjoint L2 files sharing 64 sparse deletes whose planner
    // minimum typed-size estimate (live_rows * 128) demonstrably exceeds
    // 4 writer batches (memory = 4 MiB -> batch_cap = 256 KiB, 8,872 live rows
    // -> 1,135,616 B -> out_count = 5 > 4).
    {
        let dir = tempfile::tempdir()?;
        let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
        let index: Arc<dyn PkIndex> = Arc::new(InMemoryPkIndex::default());
        let mut c = Coordinator::open(cat.clone(), index, Some(relation()), "slot", 2)?;
        let limits = CompactionLimits {
            target: 256 << 20,
            memory: 4 << 20,
            l0_trigger: 8,
        };
        c.configure_compaction(limits)?;
        c.insert(row("seed"))?;
        c.flush(5, Crash::None)?;

        let mut s = c.state().successor();
        s.lsn = 15;
        let store = cat.store();
        let rel = relation();
        let payload = "x".repeat(64);
        s.files.clear();
        s.stats.clear();
        s.additional_positions.clear();

        let mut paths = Vec::new();
        for (idx, prefix) in [(1u32, "a"), (2u32, "b")] {
            let rows: Vec<Vec<postberg_pg::PgValue>> = (0..4500u32)
                .map(|i| vec![text(&format!("{prefix}{i:04}")), text(&payload)])
                .collect();
            let batch = rel.batch(&rows)?;
            let keys: Vec<u32> = (0..4500u32).collect();
            let bytes = sorted_parquet(&batch, &keys)?;
            let path = format!("{}/data/shared-l2-{prefix}.parquet", store.root());
            let size = bytes.len() as u64;
            store.put(&path, bytes)?;
            s.files.insert(
                idx,
                DataFile {
                    path: path.clone(),
                    size,
                    count: 4500,
                    first_row: None,
                    snapshot: s.id,
                    sequence: s.sequence,
                    file_sequence_number: Some(s.sequence),
                    lsn: 10,
                    delete: None,
                },
            );
            s.stats.insert(
                idx,
                FileStats {
                    tier: Tier::L2,
                    deleted: 64,
                    dv_count: 64,
                    min_pk: EncodedPk::default().utf8(&format!("{prefix}0000")).0,
                    max_pk: EncodedPk::default().utf8(&format!("{prefix}4499")).0,
                    ..Default::default()
                },
            );
            paths.push(path);
        }

        let mut deletes = Vec::with_capacity(64);
        for i in 0..64u64 {
            let masks: Vectors = [
                (paths[0].clone(), [i].into_iter().collect()),
                (paths[1].clone(), [i].into_iter().collect()),
            ]
            .into();
            let d_path = format!("{}/data/shared-l2-del-{i:02}.parquet", store.root());
            let d_bytes = position_deletes(&masks)?;
            let d = DeleteFile {
                path: d_path.clone(),
                size: d_bytes.len() as u64,
                count: 2,
                offset: 0,
                length: 0,
                snapshot: s.id,
                sequence: s.sequence,
                file_sequence_number: Some(s.sequence),
            };
            store.put(&d_path, d_bytes)?;
            deletes.push(d);
        }
        for (idx, path) in [(1u32, &paths[0]), (2u32, &paths[1])] {
            s.files.get_mut(&idx).unwrap().delete = Some(deletes[0].clone());
            s.additional_positions
                .insert(path.clone(), deletes[1..].to_vec());
        }
        s.next_file = 2;
        s.allocate(&cat.metadata()?)?;
        cat.commit(c.state().id, &s, "overwrite")?;
        c.recover()?;

        // Confirm planner's own conservative estimate strictly exceeds 4 outputs.
        let live_rows = (4500 - 64) * 2u128;
        let planner_est = (live_rows * 128).div_ceil((limits.memory / 16) as u128);
        assert!(
            planner_est > 4,
            "planner estimate must exceed 4 outputs, got {planner_est}"
        );
        let jobs = c.compactions();
        let class_b = jobs
            .iter()
            .find(|j| j.class == Class::B)
            .expect("feasible multi-output shared L2 Class B job must be scheduled");
        assert_eq!(class_b.inputs, BTreeSet::from([1, 2]));
        let ready = c.plan_class(Some(Class::B))?.execute()?;
        c.finish(ready, Crash::None)?;
        assert!(
            c.state().files.len() >= 5,
            "expected >=5 sorted disjoint L2 outputs, got {}",
            c.state().files.len()
        );
        assert_eq!(debt(c.state(), limits).overlap, 0);
        assert!(c.state().files.values().all(|f| f.delete.is_none()));
        assert!(c.state().additional_positions.is_empty());
        assert_eq!(oracle(&cat)?.len(), (4500 - 64) * 2);
    }

    // Part B: Two sparse L2 files covering ranges A and Z share 64 delete
    // descriptors while 4 surviving L2 files overlap exclusively within the
    // intervening range M (current overlap debt == 0). Sizing A's surviving
    // rows so the writer flushes before Z produces separate A and Z intervals,
    // retires all 64 descriptors, and preserves zero overlap debt.
    {
        let dir = tempfile::tempdir()?;
        let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
        let index: Arc<dyn PkIndex> = Arc::new(InMemoryPkIndex::default());
        let mut c = Coordinator::open(cat.clone(), index, Some(relation()), "slot", 2)?;
        let limits = CompactionLimits {
            target: 256 << 20,
            memory: 4 << 20,
            l0_trigger: 8,
        };
        c.configure_compaction(limits)?;
        c.insert(row("seed"))?;
        c.flush(5, Crash::None)?;

        let mut s = c.state().successor();
        s.lsn = 15;
        let store = cat.store();
        let rel = relation();
        let payload = "p".repeat(3 << 10);
        s.files.clear();
        s.stats.clear();
        s.additional_positions.clear();

        let mut az_paths = Vec::new();
        for (idx, prefix) in [(1u32, "a"), (2u32, "z")] {
            let rows: Vec<Vec<postberg_pg::PgValue>> = (0..300u32)
                .map(|i| vec![text(&format!("{prefix}{i:04}")), text(&payload)])
                .collect();
            let batch = rel.batch(&rows)?;
            let keys: Vec<u32> = (0..300u32).collect();
            let bytes = sorted_parquet(&batch, &keys)?;
            let path = format!("{}/data/gap-l2-{prefix}.parquet", store.root());
            let size = bytes.len() as u64;
            store.put(&path, bytes)?;
            s.files.insert(
                idx,
                DataFile {
                    path: path.clone(),
                    size,
                    count: 300,
                    first_row: None,
                    snapshot: s.id,
                    sequence: s.sequence,
                    file_sequence_number: Some(s.sequence),
                    lsn: 10,
                    delete: None,
                },
            );
            s.stats.insert(
                idx,
                FileStats {
                    tier: Tier::L2,
                    deleted: 64,
                    dv_count: 64,
                    min_pk: EncodedPk::default().utf8(&format!("{prefix}0000")).0,
                    max_pk: EncodedPk::default().utf8(&format!("{prefix}0299")).0,
                    ..Default::default()
                },
            );
            az_paths.push(path);
        }

        // Four surviving L2 files overlapping exclusively within range M.
        for m_idx in 0..4u32 {
            let id = 3 + m_idx;
            let k0 = format!("m00{m_idx}");
            let k1 = format!("m99{m_idx}");
            let rows = vec![row(&k0), row(&k1)];
            let batch = rel.batch(&rows)?;
            let bytes = sorted_parquet(&batch, &[0, 1])?;
            let path = format!("{}/data/mid-l2-{m_idx}.parquet", store.root());
            let size = bytes.len() as u64;
            store.put(&path, bytes)?;
            s.files.insert(
                id,
                DataFile {
                    path,
                    size,
                    count: 2,
                    first_row: None,
                    snapshot: s.id,
                    sequence: s.sequence,
                    file_sequence_number: Some(s.sequence),
                    lsn: 10,
                    delete: None,
                },
            );
            s.stats.insert(
                id,
                FileStats {
                    tier: Tier::L2,
                    deleted: 0,
                    dv_count: 0,
                    min_pk: EncodedPk::default().utf8(&k0).0,
                    max_pk: EncodedPk::default().utf8(&k1).0,
                    ..Default::default()
                },
            );
        }

        let mut deletes = Vec::with_capacity(64);
        for i in 0..64u64 {
            let masks: Vectors = [
                (az_paths[0].clone(), [i].into_iter().collect()),
                (az_paths[1].clone(), [i].into_iter().collect()),
            ]
            .into();
            let d_path = format!("{}/data/gap-l2-del-{i:02}.parquet", store.root());
            let d_bytes = position_deletes(&masks)?;
            let d = DeleteFile {
                path: d_path.clone(),
                size: d_bytes.len() as u64,
                count: 2,
                offset: 0,
                length: 0,
                snapshot: s.id,
                sequence: s.sequence,
                file_sequence_number: Some(s.sequence),
            };
            store.put(&d_path, d_bytes)?;
            deletes.push(d);
        }
        for (idx, path) in [(1u32, &az_paths[0]), (2u32, &az_paths[1])] {
            s.files.get_mut(&idx).unwrap().delete = Some(deletes[0].clone());
            s.additional_positions
                .insert(path.clone(), deletes[1..].to_vec());
        }
        s.next_file = 6;
        s.allocate(&cat.metadata()?)?;
        cat.commit(c.state().id, &s, "overwrite")?;
        c.recover()?;

        assert_eq!(debt(c.state(), limits).overlap, 0);
        let jobs = c.compactions();
        let class_b = jobs
            .iter()
            .find(|j| j.class == Class::B)
            .expect("sparse A/Z Class B job across intervening M range must be scheduled");
        assert_eq!(class_b.inputs, BTreeSet::from([1, 2]));
        let ready = c.plan_class(Some(Class::B))?.execute()?;
        c.finish(ready, Crash::None)?;
        assert_eq!(debt(c.state(), limits).overlap, 0);
        assert!(c.state().files.values().all(|f| f.delete.is_none()));
        assert!(c.state().additional_positions.is_empty());
        assert_eq!(oracle(&cat)?.len(), (300 - 64) * 2 + 8);
    }
    Ok(())
}

#[test]
fn toast_resolution_succeeds_after_partial_retirement_of_shared_deletes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let index: Arc<dyn PkIndex> = Arc::new(InMemoryPkIndex::default());
    let mut c = Coordinator::open(cat.clone(), index, Some(relation()), "slot", 2)?;
    let pad = "t".repeat(72);

    // Seed File A and File B, then attach 64 shared position-delete objects
    // targeting BOTH File A and File B (100-byte paths), then retire File A
    // while retaining File B and all 64 shared delete objects.
    c.insert(row("seed"))?;
    c.flush(5, Crash::None)?;

    let mut s = c.state().successor();
    s.lsn = 15;
    let store = cat.store();
    let rel = relation();
    let path_a = format!("{}/data/retired-a-{pad}.parquet", store.root());
    let path_b = format!("{}/data/surviving-b-{pad}.parquet", store.root());
    let rows_b: Vec<Vec<postberg_pg::PgValue>> = (0..80u32)
        .map(|i| vec![text(&format!("b{i:02}")), text(&format!("toast-b-{i:02}"))])
        .collect();
    let batch_b = rel.batch(&rows_b)?;
    let keys_b: Vec<u32> = (0..80u32).collect();
    let bytes_b = sorted_parquet(&batch_b, &keys_b)?;
    let size_b = bytes_b.len() as u64;
    store.put(&path_b, bytes_b)?;

    let mut deletes = Vec::with_capacity(64);
    for i in 0..64u64 {
        let masks: Vectors = [
            (path_a.clone(), [i].into_iter().collect()),
            (path_b.clone(), [i].into_iter().collect()),
        ]
        .into();
        let d_path = format!("{}/data/shared-ret-{i:02}-{pad}.parquet", store.root());
        let d_bytes = position_deletes(&masks)?;
        let d = DeleteFile {
            path: d_path.clone(),
            size: d_bytes.len() as u64,
            count: 2,
            offset: 0,
            length: 0,
            snapshot: s.id,
            sequence: s.sequence,
            file_sequence_number: Some(s.sequence),
        };
        store.put(&d_path, d_bytes)?;
        deletes.push(d);
    }

    // Only File B survives (File A was compacted away), while every delete
    // object still physically carries File A's retired target path & position.
    s.files.clear();
    s.stats.clear();
    s.additional_positions.clear();
    s.files.insert(
        1,
        DataFile {
            path: path_b.clone(),
            size: size_b,
            count: 80,
            first_row: None,
            snapshot: s.id,
            sequence: s.sequence,
            file_sequence_number: Some(s.sequence),
            lsn: 10,
            delete: Some(deletes[0].clone()),
        },
    );
    s.additional_positions.insert(path_b, deletes[1..].to_vec());
    s.next_file = 1;
    s.allocate(&cat.metadata()?)?;
    cat.commit(c.state().id, &s, "overwrite")?;
    c.recover()?;

    c.update(
        vec![text("b70"), postberg_pg::PgValue::Unchanged],
        None,
        false,
    )?;
    c.flush(20, Crash::None)?;
    let live = c.live()?;
    assert_eq!(live.len(), 16);
    assert_eq!(
        live[&EncodedPk::default().utf8("b70")][1],
        text("toast-b-70")
    );
    assert!(!live.contains_key(&EncodedPk::default().utf8("b63")));
    Ok(())
}

#[test]
fn toast_resolution_ignores_v3_dv_superseded_targets_in_shared_position_deletes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let index: Arc<dyn PkIndex> = Arc::new(InMemoryPkIndex::default());
    let mut c = Coordinator::open(cat.clone(), index, Some(relation()), "slot", 2)?;
    let pad = "v".repeat(72);

    c.insert(row("seed"))?;
    c.flush(5, Crash::None)?;

    // Step 1 (v2): Commit live File A and live File B sharing 64 position-delete
    // objects with ~100-byte paths.
    let mut s2 = c.state().successor();
    s2.lsn = 15;
    let store = cat.store();
    let rel = relation();
    let path_a = format!("{}/data/v3-dv-a-{pad}.parquet", store.root());
    let path_b = format!("{}/data/v3-pos-b-{pad}.parquet", store.root());
    let rows_a: Vec<Vec<postberg_pg::PgValue>> = (0..80u32)
        .map(|i| vec![text(&format!("a{i:02}")), text(&format!("toast-a-{i:02}"))])
        .collect();
    let rows_b: Vec<Vec<postberg_pg::PgValue>> = (0..80u32)
        .map(|i| vec![text(&format!("b{i:02}")), text(&format!("toast-b-{i:02}"))])
        .collect();
    let keys: Vec<u32> = (0..80u32).collect();
    let bytes_a = sorted_parquet(&rel.batch(&rows_a)?, &keys)?;
    let bytes_b = sorted_parquet(&rel.batch(&rows_b)?, &keys)?;
    let size_a = bytes_a.len() as u64;
    let size_b = bytes_b.len() as u64;
    store.put(&path_a, bytes_a)?;
    store.put(&path_b, bytes_b)?;

    let mut deletes = Vec::with_capacity(64);
    for i in 0..64u64 {
        let masks: Vectors = [
            (path_a.clone(), [i].into_iter().collect()),
            (path_b.clone(), [i].into_iter().collect()),
        ]
        .into();
        let d_path = format!("{}/data/v3-shared-del-{i:02}-{pad}.parquet", store.root());
        let d_bytes = position_deletes(&masks)?;
        let d = DeleteFile {
            path: d_path.clone(),
            size: d_bytes.len() as u64,
            count: 2,
            offset: 0,
            length: 0,
            snapshot: s2.id,
            sequence: s2.sequence,
            file_sequence_number: Some(s2.sequence),
        };
        store.put(&d_path, d_bytes)?;
        deletes.push(d);
    }

    s2.files.clear();
    s2.stats.clear();
    s2.additional_positions.clear();
    s2.files.insert(
        1,
        DataFile {
            path: path_a.clone(),
            size: size_a,
            count: 80,
            first_row: None,
            snapshot: s2.id,
            sequence: s2.sequence,
            file_sequence_number: Some(s2.sequence),
            lsn: 10,
            delete: Some(deletes[0].clone()),
        },
    );
    s2.files.insert(
        2,
        DataFile {
            path: path_b.clone(),
            size: size_b,
            count: 80,
            first_row: None,
            snapshot: s2.id,
            sequence: s2.sequence,
            file_sequence_number: Some(s2.sequence),
            lsn: 10,
            delete: Some(deletes[0].clone()),
        },
    );
    s2.additional_positions
        .insert(path_a.clone(), deletes[1..].to_vec());
    s2.additional_positions
        .insert(path_b.clone(), deletes[1..].to_vec());
    s2.next_file = 2;
    s2.allocate(&cat.metadata()?)?;
    cat.commit(c.state().id, &s2, "overwrite")?;

    // Step 2 (upgrade to v3): Replace File A's applicable position deletes with
    // a v3 Puffin DV while retaining File A physically live. File B continues
    // referencing all 64 carried-over v2 shared position-delete objects.
    let meta_dir = dir.path().join("metadata");
    let ver: u64 = std::fs::read_to_string(meta_dir.join("version-hint.text"))?
        .trim()
        .parse()?;
    let meta_file = meta_dir.join(format!("v{ver}.metadata.json"));
    let mut meta: serde_json::Value = serde_json::from_slice(&std::fs::read(&meta_file)?)?;
    meta["format-version"] = json!(3);
    meta["next-row-id"] = json!(200);
    std::fs::write(&meta_file, serde_json::to_vec(&meta)?)?;

    let mut s3 = s2.successor();
    s3.version = 3;
    s3.lsn = 15;
    let dv_mask: Roaring64Bitmap = (0..64u64).collect();
    let dv_map: Vectors = [(path_a.clone(), dv_mask)].into();
    let puffin_bytes = write_puffin(&dv_map)?;
    let blob = puffin_blobs(&puffin_bytes)?.remove(0);
    let dv_path = format!("{}/data/v3-dv-a.puffin", store.root());
    let dv_desc = DeleteFile {
        path: dv_path.clone(),
        size: puffin_bytes.len() as u64,
        offset: blob.offset,
        length: blob.length,
        count: 64,
        snapshot: s3.id,
        sequence: s3.sequence,
        file_sequence_number: Some(s3.sequence),
    };
    store.put(&dv_path, puffin_bytes)?;
    s3.files.get_mut(&1).unwrap().delete = Some(dv_desc);
    s3.additional_positions.remove(&path_a);
    s3.allocate(&cat.metadata()?)?;
    cat.commit(s2.id, &s3, "overwrite")?;

    let mut c3 = Coordinator::open(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        3,
    )?;

    // Unchanged-TOAST update on a live row in File B must succeed without
    // charging File A's superseded target maps across the 64 shared objects.
    c3.update(
        vec![text("b70"), postberg_pg::PgValue::Unchanged],
        None,
        false,
    )?;
    c3.flush(20, Crash::None)?;
    let live = c3.live()?;
    assert_eq!(live.len(), 32);
    assert_eq!(
        live[&EncodedPk::default().utf8("b70")][1],
        text("toast-b-70")
    );
    assert_eq!(
        live[&EncodedPk::default().utf8("a70")][1],
        text("toast-a-70")
    );
    assert!(!live.contains_key(&EncodedPk::default().utf8("a63")));
    assert!(!live.contains_key(&EncodedPk::default().utf8("b63")));
    Ok(())
}

#[test]
fn long_chain_dictionary_recovery_discards_retired_large_keys() -> Result<()> {
    use sha2::Digest;

    if std::env::var_os("POSTBERG_DICT_CHAIN_CHILD").is_none() {
        let status = std::process::Command::new(std::env::current_exe()?)
            .arg("--exact")
            .arg("long_chain_dictionary_recovery_discards_retired_large_keys")
            .env("POSTBERG_DICT_CHAIN_CHILD", "1")
            .status()?;
        assert!(status.success(), "dictionary chain child failed");
        return Ok(());
    }

    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let protected = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 1)?;
    let mut c = Coordinator::open_managed(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        2,
        cp.clone(),
        binding(),
    )?;
    c.insert(row("live-old"))?;
    c.flush(10, Crash::None)?;
    c.insert(row("live-new"))?;
    c.flush(20, Crash::None)?;
    let t = cp.table("7:1").unwrap();
    let live_old_path = c.state().files[&1].path.clone();
    let live_new_path = c.state().files[&2].path.clone();
    let live_state = c.state().clone();

    // Build a 32-page dictionary chain where:
    // - page 1 (oldest) holds live file 1 (Tier::L2) + retired large ranges,
    // - pages 2..31 hold ~30 MiB of retired large historical PK ranges,
    // - page 0 (newest) holds live file 2 (Tier::L0).
    let mut prev: Option<[u8; 32]> = None;
    let big_key = hex::encode(vec![0xab_u8; 16 << 10]); // 32 KiB hex string
    let old_min = EncodedPk::default().utf8("live-old").0;
    let old_max = EncodedPk::default().utf8("live-old").0;
    let new_min = EncodedPk::default().utf8("live-new").0;
    let new_max = EncodedPk::default().utf8("live-new").0;
    let mut largest_page = 0usize;
    for depth in 1..32u32 {
        let mut ranges = BTreeMap::new();
        for k in 0..16u32 {
            let retired_id = 100 + depth * 100 + k;
            ranges.insert(retired_id, (Tier::L2, big_key.clone(), big_key.clone()));
        }
        let mut page_files = BTreeMap::new();
        if depth == 1 {
            ranges.insert(1, (Tier::L2, hex::encode(&old_min), hex::encode(&old_max)));
            page_files.insert(live_old_path.clone(), (1u32, 10u64));
        }
        let page = json!({
            "pk_codec_version": postberg_index::PK_CODEC_VERSION,
            "binding": [t.binding.table_uuid, t.dict_generation],
            "ranges": ranges,
            "previous": prev,
            "files": page_files,
            "high_water": 100 + depth * 100 + 20,
        });
        let bytes = serde_json::to_vec(&page)?;
        largest_page = largest_page.max(bytes.len());
        let hash: [u8; 32] = sha2::Sha256::digest(&bytes).into();
        let key = format!("{}/dict/{}.bin", protected.root(), hex::encode(hash));
        protected.put(&key, bytes)?;
        prev = Some(hash);
    }
    let head_page = json!({
        "pk_codec_version": postberg_index::PK_CODEC_VERSION,
        "binding": [t.binding.table_uuid, t.dict_generation],
        "ranges": {
            "2": [Tier::L0, hex::encode(&new_min), hex::encode(&new_max)]
        },
        "previous": prev,
        "files": {
            live_new_path: [2u32, 20u64]
        },
        "high_water": 5000u32,
    });
    let head_bytes = serde_json::to_vec(&head_page)?;
    largest_page = largest_page.max(head_bytes.len());
    let head_hash: [u8; 32] = sha2::Sha256::digest(&head_bytes).into();
    protected.put(
        &format!("{}/dict/{}.bin", protected.root(), hex::encode(head_hash)),
        head_bytes,
    )?;
    let mut t_val = serde_json::to_value(&t)?;
    t_val["dictionary"] = json!(head_hash.to_vec());
    t_val["recovery"] = json!({
        "resident": c.resident_bytes_for_dispatch(),
        "dictionary_page": largest_page,
    });
    let t: postberg_engine::checkpoint::TableCheckpoint = serde_json::from_value(t_val)?;

    // Measure actual incremental Rust heap usage around restore_dictionary:
    // ~31 MiB of retired historical ranges must be dropped page-by-page so
    // incremental peak physical heap stays well under 8 MiB, while BOTH the
    // oldest-page and newest-page live ranges are accurately restored.
    let mut restored = read_raw_table_state(&*cat.store(), &cat.metadata()?, "main")?.unwrap();
    restored.lsn = live_state.lsn;
    restored.epoch = live_state.epoch;
    restored.reset_generation = live_state.reset_generation;
    restored.relation = live_state.relation.clone();
    restored.slot = live_state.slot.clone();
    let pressure = postberg_engine::Credits::reserve(
        postberg_engine::Credits::available().saturating_sub(24 << 20),
    )?;
    let (_, _, peak_heap) = scale::measure_heap(|| Ok(cp.restore_dictionary(&t, &mut restored)?))?;
    drop(pressure);
    assert!(
        peak_heap < (8 << 20),
        "long-chain dictionary restore retained retired ranges: peak physical heap {peak_heap} B >= 8 MiB"
    );
    assert_eq!(restored.files.len(), 2);
    assert!(restored.files.contains_key(&1) && restored.files.contains_key(&2));
    assert_eq!(restored.stats[&1].tier, Tier::L2);
    assert_eq!(restored.stats[&1].min_pk, old_min);
    assert_eq!(restored.stats[&1].max_pk, old_max);
    assert_eq!(restored.stats[&2].tier, Tier::L0);
    assert_eq!(restored.stats[&2].min_pk, new_min);
    assert_eq!(restored.stats[&2].max_pk, new_max);
    Ok(())
}

#[test]
fn gc_sweep_aborts_with_zero_deletes_on_corrupt_historical_manifest() -> Result<()> {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    struct CountingDeleteStore {
        inner: Arc<dyn Store>,
        deletes: Arc<AtomicUsize>,
    }
    impl Store for CountingDeleteStore {
        fn root(&self) -> &str {
            self.inner.root()
        }
        fn get(&self, path: &str) -> IcebergResult<bytes::Bytes> {
            self.inner.get(path)
        }
        fn get_bounded(&self, path: &str, limit: usize) -> IcebergResult<bytes::Bytes> {
            self.inner.get_bounded(path, limit)
        }
        fn get_uncached(&self, path: &str, limit: usize) -> IcebergResult<bytes::Bytes> {
            self.inner.get_uncached(path, limit)
        }
        fn get_with_etag(
            &self,
            path: &str,
            limit: usize,
        ) -> IcebergResult<Option<(bytes::Bytes, String)>> {
            self.inner.get_with_etag(path, limit)
        }
        fn put(&self, path: &str, data: Vec<u8>) -> IcebergResult<()> {
            self.inner.put(path, data)
        }
        fn put_if_none_match(&self, path: &str, data: Vec<u8>) -> IcebergResult<String> {
            self.inner.put_if_none_match(path, data)
        }
        fn put_if_match(&self, path: &str, data: Vec<u8>, etag: &str) -> IcebergResult<String> {
            self.inner.put_if_match(path, data, etag)
        }
        fn list_prefix(&self, prefix: &str) -> IcebergResult<Vec<String>> {
            self.inner.list_prefix(prefix)
        }
        fn delete(&self, path: &str) -> IcebergResult<()> {
            self.deletes.fetch_add(1, Ordering::SeqCst);
            self.inner.delete(path)
        }
    }
    struct SpyCat {
        inner: Arc<LocalFsCatalog>,
        store: Arc<dyn Store>,
    }
    impl IcebergCatalog for SpyCat {
        fn store(&self) -> Arc<dyn Store> {
            self.store.clone()
        }
        fn retention(&self) -> Option<Retention> {
            self.inner.retention()
        }
        fn is_exclusive_local(&self) -> bool {
            self.inner.is_exclusive_local()
        }
        fn metadata(&self) -> IcebergResult<serde_json::Value> {
            self.inner.metadata()
        }
        fn prepare(&self, s: &State) -> IcebergResult<()> {
            self.inner.prepare(s)
        }
        fn load(&self) -> IcebergResult<Option<State>> {
            self.inner.load()
        }
        fn submit(&self, body: &serde_json::Value) -> IcebergResult<()> {
            self.inner.submit(body)
        }
    }

    let (_dir, cat, cp, mut c) = fixture(2)?;
    c.insert(row("hist-only"))?;
    c.flush(10, Crash::None)?;
    let f1_path = c.state().files[&1].path.clone();
    let s1_id = c.state().id;

    // Advance head to healthy S2 replacing F1 while retaining S1 in history.
    let mut s2 = c.state().successor();
    binpack(&cat, &mut s2, &[vec!["hist-only".into()]])?;
    c.recover()?;
    assert!(!c.state().files.values().any(|f| f.path == f1_path));

    // Corrupt S1's manifest into a structurally valid shorter Avro container
    // with 0 records (omitting F1) while S1's manifest-list still declares 1 file.
    let meta = cat.metadata()?;
    let s1 = meta["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["snapshot-id"] == s1_id)
        .unwrap();
    let s1_list = s1["manifest-list"].as_str().unwrap();
    let m_records = avro_records(&*cat.store(), s1_list)?;
    let s1_manifest_path = m_records[0]["manifest_path"].as_str().unwrap().to_owned();
    let empty_schema = apache_avro::Schema::parse_str(
        r#"{"type":"record","name":"manifest_entry","fields":[{"name":"status","type":"int"}]}"#,
    )?;
    let mut writer = apache_avro::Writer::new(&empty_schema, Vec::new())?;
    writer.flush()?;
    let shorter = writer.into_inner()?;
    cat.store().put(&s1_manifest_path, shorter)?;

    let deletes = Arc::new(AtomicUsize::new(0));
    let spy_store: Arc<dyn Store> = Arc::new(CountingDeleteStore {
        inner: cat.store(),
        deletes: deletes.clone(),
    });
    let spy_cat = SpyCat {
        inner: cat.clone(),
        store: spy_store,
    };
    let b = cp.table("7:1").unwrap().binding;
    assert!(cp.sweep(&b, &spy_cat, owner(), || Ok(())).is_err());
    assert_eq!(
        deletes.load(Ordering::SeqCst),
        0,
        "corrupt historical manifest must abort GC before issuing any DELETE"
    );
    assert!(cat.store().get(&f1_path).is_ok());
    Ok(())
}

#[test]
fn gc_sweep_overlapping_history_bounds_manifest_cache_heap() -> Result<()> {
    let (_dir, cat, cp, mut c) = fixture(2)?;
    let store = cat.store();
    let rel = relation();
    let pad = "h".repeat(80);

    // Seed 250 live files with ~120-byte paths in snapshot 1, plus one genuine
    // abandoned Postberg staging object from a discarded compaction.
    c.insert(row("seed"))?;
    c.flush(10, Crash::None)?;
    let staged = c.plan()?.execute()?;
    c.discard_compaction(staged)?;
    let mut s = c.state().successor();
    s.lsn = 15;
    s.files.clear();
    s.stats.clear();
    let batch = rel.batch(&[row("r0")])?;
    let parquet_bytes = sorted_parquet(&batch, &[0])?;
    let mut live_paths = Vec::with_capacity(250);
    for i in 1..=250u32 {
        let p = format!("{}/data/overlap-{i:04}-{pad}.parquet", store.root());
        store.put(&p, parquet_bytes.clone())?;
        s.files.insert(
            i,
            DataFile {
                path: p.clone(),
                size: parquet_bytes.len() as u64,
                count: 1,
                first_row: None,
                snapshot: s.id,
                sequence: s.sequence,
                file_sequence_number: Some(s.sequence),
                lsn: 15,
                delete: None,
            },
        );
        live_paths.push(p);
    }
    s.next_file = 250;
    s.allocate(&cat.metadata()?)?;
    cat.commit(c.state().id, &s, "overwrite")?;

    // Publish 60 historical snapshots writing fresh manifest paths that all
    // carry the same 250 live files (15,000 total manifest entries).
    let mut parent = s.id;
    let mut cur = s;
    for step in 0..60u64 {
        let mut next = cur.successor();
        next.lsn = 20 + step;
        next.allocate(&cat.metadata()?)?;
        cat.commit(parent, &next, "overwrite")?;
        parent = next.id;
        cur = next;
    }
    let b = cp.table("7:1").unwrap().binding;
    let (removed, live_delta, peak_heap) =
        scale::measure_heap(|| Ok(cp.sweep(&b, &*cat, owner(), || Ok(()))?))?;
    // Streaming directly into the shared deduplicated mark set keeps retained
    // memory proportional to unique live paths (~250), not snapshots * files
    // (15,000). Verify peak incremental heap stays well below 2 MiB.
    assert!(
        peak_heap < (2 << 20),
        "overlapping historical sweep exceeded bounded heap: peak={peak_heap} B, live_delta={live_delta} B"
    );
    assert!(
        !removed.is_empty(),
        "abandoned Postberg staging object must be collected"
    );
    for p in &live_paths {
        assert!(store.get(p).is_ok(), "live object {p} must be preserved");
    }
    Ok(())
}

#[test]
fn publication_worker_reconciliation_uses_configured_spool_dir() -> Result<()> {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    struct ObserveSpoolCatalog {
        inner: Arc<LocalFsCatalog>,
        spool_dir: std::path::PathBuf,
        saw_tempdir: Arc<AtomicBool>,
    }
    impl IcebergCatalog for ObserveSpoolCatalog {
        fn store(&self) -> Arc<dyn Store> {
            self.inner.store()
        }
        fn retention(&self) -> Option<Retention> {
            self.inner.retention()
        }
        fn is_exclusive_local(&self) -> bool {
            self.inner.is_exclusive_local()
        }
        fn metadata(&self) -> IcebergResult<serde_json::Value> {
            if std::fs::read_dir(&self.spool_dir)
                .ok()
                .is_some_and(|mut it| it.next().is_some())
            {
                self.saw_tempdir.store(true, Ordering::SeqCst);
            }
            self.inner.metadata()
        }
        fn prepare(&self, s: &State) -> IcebergResult<()> {
            self.inner.prepare(s)
        }
        fn load(&self) -> IcebergResult<Option<State>> {
            self.inner.load()
        }
        fn submit(&self, body: &serde_json::Value) -> IcebergResult<()> {
            self.inner.submit(body)
        }
    }

    let dir = tempfile::tempdir()?;
    let spool_dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let cp = Checkpoint::acquire_after_drain(Arc::new(MemoryStore::default()), &slot(), 1)?;
    cp.trust_external_replacements();
    let saw_tempdir = Arc::new(AtomicBool::new(false));
    let spy = Arc::new(ObserveSpoolCatalog {
        inner: cat.clone(),
        spool_dir: spool_dir.path().to_path_buf(),
        saw_tempdir: saw_tempdir.clone(),
    });
    let pool = postberg_engine::SpillPool::new(spool_dir.path())?;
    let mut c = Coordinator::open_managed_with_spool(
        spy,
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        2,
        cp,
        binding(),
        Some((pool, 1 << 20)),
    )?;
    c.insert(row("sp-a"))?;
    c.flush(10, Crash::None)?;
    let mut rep = c.state().successor();
    binpack(&cat, &mut rep, &[vec!["sp-a".into()]])?;
    saw_tempdir.store(false, Ordering::SeqCst);
    c.insert(row("sp-b"))?;
    let installed = c.dispatch(20)?.run()?;
    c.install(installed)?;
    assert!(
        saw_tempdir.load(Ordering::SeqCst),
        "publication worker reconciliation must create scratch tempdirs inside configured spool_dir"
    );
    Ok(())
}

#[test]
fn compaction_ready_retains_output_metadata_credits_until_consumed() -> Result<()> {
    if std::env::var_os("POSTBERG_COMPACT_CREDITS_CHILD").is_none() {
        let status = std::process::Command::new(std::env::current_exe()?)
            .arg("--exact")
            .arg("compaction_ready_retains_output_metadata_credits_until_consumed")
            .env("POSTBERG_COMPACT_CREDITS_CHILD", "1")
            .status()?;
        assert!(status.success(), "compaction credits child failed");
        return Ok(());
    }

    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let mut c = Coordinator::open(
        cat,
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        2,
    )?;
    let limits = CompactionLimits {
        target: 256 << 20,
        memory: 8 << 20,
        l0_trigger: 2,
    };
    c.configure_compaction(limits)?;
    let big_pk = "k".repeat(4096);
    c.insert(vec![text(&format!("a-{big_pk}")), text("v1")])?;
    c.flush(10, Crash::None)?;
    c.insert(vec![text(&format!("b-{big_pk}")), text("v2")])?;
    c.flush(20, Crash::None)?;

    let before_plan = postberg_engine::Credits::available();
    let plan = c.plan()?;
    let after_plan = postberg_engine::Credits::available();
    assert!(
        after_plan < before_plan,
        "CompactionPlan must reserve its own state credits ({before_plan} -> {after_plan})"
    );
    let ready = plan.execute()?;
    let after_execute = postberg_engine::Credits::available();
    assert!(
        after_execute + 8192 <= after_plan,
        "CompactionReady must independently retain output metadata credits beyond the plan baseline ({after_plan} -> {after_execute})"
    );
    c.discard_compaction(ready)?;
    let after_discard = postberg_engine::Credits::available();
    assert_eq!(
        after_discard, before_plan,
        "discard_compaction must release both plan and output metadata credits"
    );
    Ok(())
}

#[test]
fn legacy_m2a_prepared_intent_replays_under_exclusive_and_blocks_under_catalog_retention()
-> Result<()> {
    use sha2::Digest;

    struct LegacyIntentSetup {
        _dir: tempfile::TempDir,
        cat: Arc<LocalFsCatalog>,
        protected: Arc<MemoryStore>,
        staged: Vec<String>,
    }

    // Helper: create a managed table, flush S1, crash BeforeCatalog on S2, then
    // strip staged_at_ms & protection_deadline_ms from the persisted PREPARED
    // object so it matches an M2-A checkpoint upgraded to M2-B.
    let setup_legacy_intent = || -> Result<LegacyIntentSetup> {
        let dir = tempfile::tempdir()?;
        let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
        let protected = Arc::new(MemoryStore::default());
        let cp = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 1)?;
        let mut c = Coordinator::open_managed(
            cat.clone(),
            Arc::new(InMemoryPkIndex::default()),
            Some(relation()),
            "slot",
            2,
            cp.clone(),
            binding(),
        )?;
        c.insert(row("base"))?;
        c.flush(10, Crash::None)?;
        c.insert(row("legacy-replay"))?;
        assert!(c.flush(20, Crash::BeforeCatalog).is_err());
        let b = cp.table("7:1").unwrap().binding;
        let pending = cp.pending(&b)?.expect("pending intent");
        let staged = pending.staged_object_uris.clone();
        drop(c);
        drop(cp);

        // Rewrite persisted prepared intent JSON to omit M2-B staging timestamps.
        let root_path = format!("{}/root.json", protected.root());
        let mut root: serde_json::Value = serde_json::from_slice(&protected.get(&root_path)?)?;
        let intent_manifest_hash: Vec<u8> =
            serde_json::from_value(root["intent_manifest_sha256"].clone())?;
        let intent_manifest_path = format!(
            "{}/intents/{}.bin",
            protected.root(),
            hex::encode(&intent_manifest_hash)
        );
        let mut intent_dir: serde_json::Value =
            serde_json::from_slice(&protected.get(&intent_manifest_path)?)?;
        let prepared_path = format!("{}/intents/{}.json", protected.root(), pending.intent_id);
        let mut typed_prep: postberg_engine::checkpoint::Prepared =
            serde_json::from_slice(&protected.get(&prepared_path)?)?;
        typed_prep.staged_at_ms = 0;
        typed_prep.protection_deadline_ms = 0;
        let new_prep_bytes = serde_json::to_vec(&typed_prep)?;
        let new_prep_hash: [u8; 32] = sha2::Sha256::digest(&new_prep_bytes).into();
        protected.put(&prepared_path, new_prep_bytes)?;
        intent_dir["Inline"][&pending.intent_id] = json!(new_prep_hash.to_vec());
        let new_manifest_bytes = serde_json::to_vec(&intent_dir)?;
        let new_manifest_hash: [u8; 32] = sha2::Sha256::digest(&new_manifest_bytes).into();
        protected.put(
            &format!(
                "{}/intents/{}.bin",
                protected.root(),
                hex::encode(new_manifest_hash)
            ),
            new_manifest_bytes,
        )?;
        root["intent_manifest_sha256"] = json!(new_manifest_hash.to_vec());
        root["transition_digest"] = json!([0u8; 32].to_vec());
        let mut typed_root: postberg_engine::checkpoint::CheckpointRoot =
            serde_json::from_value(root)?;
        typed_root.transition_digest = [0u8; 32];
        let checksum: [u8; 32] = sha2::Sha256::digest(serde_json::to_vec(&typed_root)?).into();
        typed_root.transition_digest = checksum;
        protected.put(&root_path, serde_json::to_vec(&typed_root)?)?;
        Ok(LegacyIntentSetup {
            _dir: dir,
            cat,
            protected,
            staged,
        })
    };

    // Case 1: Proven exclusive retention + intact staged objects replays cleanly.
    {
        let setup = setup_legacy_intent()?;
        let cp2 = Checkpoint::acquire_after_drain(setup.protected, &slot(), 2)?;
        let reopened = Coordinator::open_managed(
            setup.cat.clone(),
            Arc::new(InMemoryPkIndex::default()),
            Some(relation()),
            "slot",
            2,
            cp2,
            binding(),
        )?;
        assert_eq!(reopened.state().lsn, 20);
        assert_eq!(
            oracle(&setup.cat)?.into_keys().collect::<Vec<_>>(),
            vec!["base", "legacy-replay"]
        );
    }

    // Case 2: Exclusive retention + missing staged object fails closed before replay.
    {
        let setup = setup_legacy_intent()?;
        assert!(!setup.staged.is_empty());
        setup.cat.store().delete(&setup.staged[0])?;
        let cp2 = Checkpoint::acquire_after_drain(setup.protected, &slot(), 2)?;
        assert!(
            Coordinator::open_managed(
                setup.cat,
                Arc::new(InMemoryPkIndex::default()),
                Some(relation()),
                "slot",
                2,
                cp2,
                binding(),
            )
            .is_err()
        );
    }

    // Case 3: Remote/non-exclusive catalog with affirmative Postberg-owned
    // retention replays cleanly after authoritative object verification.
    {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        struct RemotePolicyWrap {
            inner: Arc<LocalFsCatalog>,
            policy: Option<Retention>,
            submits: Arc<AtomicUsize>,
        }
        impl IcebergCatalog for RemotePolicyWrap {
            fn store(&self) -> Arc<dyn Store> {
                self.inner.store()
            }
            fn retention(&self) -> Option<Retention> {
                self.policy
            }
            fn is_exclusive_local(&self) -> bool {
                false
            }
            fn metadata(&self) -> IcebergResult<serde_json::Value> {
                self.inner.metadata()
            }
            fn prepare(&self, s: &State) -> IcebergResult<()> {
                self.inner.prepare(s)
            }
            fn load(&self) -> IcebergResult<Option<State>> {
                self.inner.load()
            }
            fn submit(&self, body: &serde_json::Value) -> IcebergResult<()> {
                self.submits.fetch_add(1, Ordering::SeqCst);
                self.inner.submit(body)
            }
        }

        // 3a: Affirmative Retention::Postberg on a remote catalog replays.
        {
            let setup = setup_legacy_intent()?;
            let submits = Arc::new(AtomicUsize::new(0));
            let wrapped = Arc::new(RemotePolicyWrap {
                inner: setup.cat.clone(),
                policy: Some(Retention::postberg(
                    postberg_iceberg::Exclusion::InceptionExclusion,
                    false,
                )),
                submits: submits.clone(),
            });
            let cp2 = Checkpoint::acquire_after_drain(setup.protected, &slot(), 2)?;
            let reopened = Coordinator::open_managed(
                wrapped,
                Arc::new(InMemoryPkIndex::default()),
                Some(relation()),
                "slot",
                2,
                cp2,
                binding(),
            )?;
            assert_eq!(reopened.state().lsn, 20);
            assert_eq!(submits.load(Ordering::SeqCst), 1);
            assert_eq!(
                oracle(&setup.cat)?.into_keys().collect::<Vec<_>>(),
                vec!["base", "legacy-replay"]
            );
        }

        // 3b: Unconfigured remote catalog (retention == None, not exclusive
        // local) MUST fail closed with 0 submissions and preserved intent.
        {
            let setup = setup_legacy_intent()?;
            let submits = Arc::new(AtomicUsize::new(0));
            let wrapped = Arc::new(RemotePolicyWrap {
                inner: setup.cat,
                policy: None,
                submits: submits.clone(),
            });
            let cp2 = Checkpoint::acquire_after_drain(setup.protected, &slot(), 2)?;
            let err = Coordinator::open_managed(
                wrapped,
                Arc::new(InMemoryPkIndex::default()),
                Some(relation()),
                "slot",
                2,
                cp2.clone(),
                binding(),
            )
            .err()
            .expect("unconfigured remote catalog must reject legacy PREPARED intent");
            assert!(err.to_string().contains("unproven staging time"), "{err:#}");
            assert_eq!(submits.load(Ordering::SeqCst), 0);
            let b = cp2.table("7:1").unwrap().binding;
            assert!(
                cp2.pending(&b)?.is_some(),
                "rejected legacy intent must remain preserved in checkpoint"
            );
        }

        // 3c: Catalog-managed retention MUST fail closed with 0 submissions and
        // preserved intent.
        {
            let setup = setup_legacy_intent()?;
            let submits = Arc::new(AtomicUsize::new(0));
            let wrapped = Arc::new(RemotePolicyWrap {
                inner: setup.cat,
                policy: Some(Retention::Catalog {
                    max_snapshot_age_hours: 2,
                    min_snapshots_to_keep: 3,
                    min_commit_interval_ms: 1000,
                    consumer_lifetime_ms: 1000,
                    stage_to_outcome_ms: 500,
                    post_to_outcome_ms: 100,
                    orphan_window_ms: 600,
                }),
                submits: submits.clone(),
            });
            let cp2 = Checkpoint::acquire_after_drain(setup.protected, &slot(), 2)?;
            let err = Coordinator::open_managed(
                wrapped,
                Arc::new(InMemoryPkIndex::default()),
                Some(relation()),
                "slot",
                2,
                cp2.clone(),
                binding(),
            )
            .err()
            .expect("catalog-managed retention must reject legacy PREPARED intent");
            assert!(err.to_string().contains("unproven staging time"), "{err:#}");
            assert_eq!(submits.load(Ordering::SeqCst), 0);
            let b = cp2.table("7:1").unwrap().binding;
            assert!(
                cp2.pending(&b)?.is_some(),
                "rejected legacy intent must remain preserved in checkpoint"
            );
        }
    }
    Ok(())
}

#[test]
fn legacy_m2a_sharded_leases_upgrade_preserves_unchanged_shards() -> Result<()> {
    use sha2::Digest;

    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let protected = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 1)?;
    let mut c = Coordinator::open_managed(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        2,
        cp.clone(),
        binding(),
    )?;
    c.insert(row("seed"))?;
    c.flush(10, Crash::None)?;
    c.insert(row("resolve-me"))?;
    assert!(c.flush(20, Crash::BeforeCatalog).is_err());
    let b = cp.table("7:1").unwrap().binding;
    let real_pending = cp.pending(&b)?.expect("pending intent");
    drop(c);
    drop(cp);

    // Rewrite the checkpoint's leases and intents into genuine M2-A sharded
    // format (>32 leases across multiple buckets) where every Lease JSON
    // carries ONLY the M2-A fields (no staged_at_ms / protection_deadline_ms).
    let root_path = format!("{}/root.json", protected.root());
    let mut root: serde_json::Value = serde_json::from_slice(&protected.get(&root_path)?)?;
    let real_prep_bytes = protected.get(&format!(
        "{}/intents/{}.json",
        protected.root(),
        real_pending.intent_id
    ))?;
    let real_prep_hash: [u8; 32] = sha2::Sha256::digest(&real_prep_bytes).into();

    #[derive(serde::Serialize)]
    struct LegacyM2ALease {
        gc_epoch: u64,
        binding: postberg_engine::checkpoint::Binding,
        data_prefix: String,
        metadata_prefix: String,
    }

    let bucket_of = |key: &str| -> u8 { sha2::Sha256::digest(key.as_bytes())[0] >> 4 };
    let mut lease_buckets: BTreeMap<u8, BTreeMap<String, LegacyM2ALease>> = BTreeMap::new();
    let mut intent_buckets: BTreeMap<u8, BTreeMap<String, [u8; 32]>> = BTreeMap::new();

    // Entry 0: the real pending intent for table 7:1 (which we will resolve).
    let legacy_lease_for =
        |tbl_binding: postberg_engine::checkpoint::Binding, idx: usize| LegacyM2ALease {
            gc_epoch: 0,
            binding: tbl_binding,
            data_prefix: format!("memory://store/data/legacy-{idx}/"),
            metadata_prefix: format!("memory://store/metadata/legacy-{idx}/"),
        };
    lease_buckets
        .entry(bucket_of(&real_pending.intent_id))
        .or_default()
        .insert(
            real_pending.intent_id.clone(),
            legacy_lease_for(b.clone(), 0),
        );
    intent_buckets
        .entry(bucket_of(&real_pending.intent_id))
        .or_default()
        .insert(real_pending.intent_id.clone(), real_prep_hash);

    // Entries 1..34: 33 additional M2-A leases distributed across multiple shards.
    for i in 1..34usize {
        let id = format!("legacy-intent-{i:02}");
        let mut other_b = b.clone();
        other_b.source_relation_incarnation.table_oid = 100 + i as u32;
        other_b.table_uuid = format!("legacy-uuid-{i:02}");
        let mut fake_prep: postberg_engine::checkpoint::Prepared =
            serde_json::from_slice(&real_prep_bytes)?;
        fake_prep.intent_id = id.clone();
        fake_prep.successor.binding = other_b.clone();
        let fake_bytes = serde_json::to_vec(&fake_prep)?;
        let fake_hash: [u8; 32] = sha2::Sha256::digest(&fake_bytes).into();
        protected.put(
            &format!("{}/intents/{id}.json", protected.root()),
            fake_bytes,
        )?;
        lease_buckets
            .entry(bucket_of(&id))
            .or_default()
            .insert(id.clone(), legacy_lease_for(other_b, i));
        intent_buckets
            .entry(bucket_of(&id))
            .or_default()
            .insert(id, fake_hash);
    }
    assert!(lease_buckets.len() > 1, "leases must span multiple shards");

    let mut lease_shards: BTreeMap<u8, Vec<u8>> = BTreeMap::new();
    for (bucket, group) in &lease_buckets {
        let bytes = serde_json::to_vec(group)?;
        let hash: [u8; 32] = sha2::Sha256::digest(&bytes).into();
        protected.put(
            &format!("{}/leases/{}.bin", protected.root(), hex::encode(hash)),
            bytes,
        )?;
        lease_shards.insert(*bucket, hash.to_vec());
    }
    let lease_dir_bytes = serde_json::to_vec(&json!({ "Shards": lease_shards }))?;
    let lease_dir_hash: [u8; 32] = sha2::Sha256::digest(&lease_dir_bytes).into();
    protected.put(
        &format!(
            "{}/leases/{}.bin",
            protected.root(),
            hex::encode(lease_dir_hash)
        ),
        lease_dir_bytes,
    )?;

    let mut intent_shards: BTreeMap<u8, Vec<u8>> = BTreeMap::new();
    for (bucket, group) in &intent_buckets {
        let bytes = serde_json::to_vec(group)?;
        let hash: [u8; 32] = sha2::Sha256::digest(&bytes).into();
        protected.put(
            &format!("{}/intents/{}.bin", protected.root(), hex::encode(hash)),
            bytes,
        )?;
        intent_shards.insert(*bucket, hash.to_vec());
    }
    let intent_dir_bytes = serde_json::to_vec(&json!({ "Shards": intent_shards }))?;
    let intent_dir_hash: [u8; 32] = sha2::Sha256::digest(&intent_dir_bytes).into();
    protected.put(
        &format!(
            "{}/intents/{}.bin",
            protected.root(),
            hex::encode(intent_dir_hash)
        ),
        intent_dir_bytes,
    )?;

    root["lease_manifest_sha256"] = json!(lease_dir_hash.to_vec());
    root["intent_manifest_sha256"] = json!(intent_dir_hash.to_vec());
    root["transition_digest"] = json!([0u8; 32].to_vec());
    let mut typed_root: postberg_engine::checkpoint::CheckpointRoot = serde_json::from_value(root)?;
    typed_root.transition_digest = [0u8; 32];
    let checksum: [u8; 32] = sha2::Sha256::digest(serde_json::to_vec(&typed_root)?).into();
    typed_root.transition_digest = checksum;
    protected.put(&root_path, serde_json::to_vec(&typed_root)?)?;

    // Open with M2-B, resolve the single real intent (leaving 33 leases across
    // unchanged M2-A shards), then reopen the checkpoint at epoch 3. Every
    // unchanged shard hash must still resolve cleanly in storage.
    let cp2 = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 2)?;
    let reopened = Coordinator::open_managed(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        2,
        cp2,
        binding(),
    )?;
    assert_eq!(reopened.state().lsn, 20);
    drop(reopened);

    let cp3 = Checkpoint::acquire_after_drain(protected, &slot(), 3)?;
    assert!(cp3.pending(&b)?.is_none());
    for i in 1..34usize {
        let mut other_b = b.clone();
        other_b.source_relation_incarnation.table_oid = 100 + i as u32;
        other_b.table_uuid = format!("legacy-uuid-{i:02}");
        assert!(
            cp3.pending(&other_b)?.is_some(),
            "unchanged legacy lease shard for table {i} must survive upgrade & reopen"
        );
    }
    Ok(())
}

#[test]
fn current_format_prepared_intent_requires_proven_remote_retention() -> Result<()> {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    struct RemoteNoRetentionWrap {
        inner: Arc<LocalFsCatalog>,
        policy: Option<Retention>,
        submissions: Arc<AtomicUsize>,
    }
    impl IcebergCatalog for RemoteNoRetentionWrap {
        fn store(&self) -> Arc<dyn Store> {
            self.inner.store()
        }
        fn retention(&self) -> Option<Retention> {
            self.policy
        }
        fn is_exclusive_local(&self) -> bool {
            false
        }
        fn metadata(&self) -> IcebergResult<serde_json::Value> {
            self.inner.metadata()
        }
        fn prepare(&self, s: &State) -> IcebergResult<()> {
            self.inner.prepare(s)
        }
        fn load(&self) -> IcebergResult<Option<State>> {
            self.inner.load()
        }
        fn submit(&self, body: &serde_json::Value) -> IcebergResult<()> {
            self.submissions.fetch_add(1, Ordering::SeqCst);
            self.inner.submit(body)
        }
    }

    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path().join("table"))?);
    let protected: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 1)?;
    let mut c = Coordinator::open_managed(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        2,
        cp.clone(),
        binding(),
    )?;
    let b = cp.table("7:1").unwrap().binding;
    c.insert(row("base"))?;
    c.flush(10, Crash::None)?;

    // Part A: Non-exclusive remote managed staging without [retention] must fail closed.
    let remote_unconfigured_dir = tempfile::tempdir()?;
    let remote_cat = Arc::new(LocalFsCatalog::new(remote_unconfigured_dir.path())?);
    let remote_store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let remote_cp = Checkpoint::acquire_after_drain(remote_store, &slot(), 1)?;
    let remote_subs = Arc::new(AtomicUsize::new(0));
    let remote_wrap = Arc::new(RemoteNoRetentionWrap {
        inner: remote_cat.clone(),
        policy: None,
        submissions: remote_subs.clone(),
    });
    let mut remote_coord = Coordinator::open_managed(
        remote_wrap,
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        2,
        remote_cp,
        binding(),
    )?;
    remote_coord.insert(row("unproven-stage"))?;
    let stage_err = remote_coord
        .flush(10, Crash::None)
        .expect_err("non-exclusive remote staging without retention must fail closed");
    assert!(
        stage_err.to_string().contains("unproven remote retention"),
        "{stage_err:#}"
    );
    assert_eq!(remote_subs.load(Ordering::SeqCst), 0);

    // Part B: Current-format PREPARED intent (nonzero staged_at_ms, u64::MAX
    // deadline) with a missing staged Parquet object must NOT replay against a
    // non-exclusive remote catalog without configured retention.
    c.insert(row("current-format"))?;
    assert!(c.flush(20, Crash::BeforeCatalog).is_err());
    let pending = cp.pending(&b)?.expect("current-format PREPARED intent");
    assert!(pending.staged_at_ms > 0);
    assert_eq!(pending.protection_deadline_ms, u64::MAX);
    // Simulate remote orphan removal deleting the staged Parquet object.
    let staged_parquet = pending
        .staged_object_uris
        .iter()
        .find(|u| u.ends_with(".parquet"))
        .expect("staged parquet object")
        .clone();
    cat.store().delete(&staged_parquet)?;
    drop(c);

    let submissions = Arc::new(AtomicUsize::new(0));
    let remote_none = Arc::new(RemoteNoRetentionWrap {
        inner: cat.clone(),
        policy: None,
        submissions: submissions.clone(),
    });
    let cp2 = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 2)?;
    let err = match Coordinator::open_managed(
        remote_none,
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        2,
        cp2,
        b.clone(),
    ) {
        Ok(_) => {
            return Err(
                exn::Exn::new(EngineError::new("expected unproven remote replay to fail")).into(),
            );
        }
        Err(e) => e,
    };
    assert!(
        err.to_string().contains("unproven remote retention"),
        "{err:#}"
    );
    assert_eq!(
        submissions.load(Ordering::SeqCst),
        0,
        "unproven remote replay must issue zero catalog submissions"
    );
    // Intent must remain preserved in checkpoint for operator recovery.
    let cp3 = Checkpoint::acquire_after_drain(protected, &slot(), 3)?;
    assert!(
        cp3.pending(&b)?.is_some(),
        "fenced current-format intent must be preserved"
    );
    Ok(())
}

#[test]
fn reconcile_wide_key_singleton_files_admits_range_memory_before_index_install() -> Result<()> {
    let (_dir, cat, cp, mut c) = fixture(2)?;
    let rel = relation();
    let pad = "k".repeat(8 * 1024);

    // Seed 120 distinct wide-key rows (~8 KiB each) in a single compact file.
    let mut keys = Vec::with_capacity(120);
    for i in 0..120u32 {
        let k = format!("{i:04}-{pad}");
        c.insert(row(&k))?;
        keys.push(k);
    }
    c.flush(10, Crash::None)?;
    let before_snap = c.state().id;

    // External replacement redistributes the same 120 rows into 120 singleton
    // files: 120 * 2 * 8 KiB = ~1.92 MiB raw endpoints -> ~7.7 MiB admitted
    // range+view+dictionary memory.
    let groups: Vec<Vec<String>> = keys.iter().map(|k| vec![k.clone()]).collect();
    let mut next = c.state().successor();
    binpack(&cat, &mut next, &groups)?;
    let external_snap = next.id;
    assert_ne!(external_snap, before_snap);

    // Part A: Under a tight 4 MiB range budget, standalone verification
    // enters rekey() directly and must reject via incremental admission
    // BEFORE cloning all endpoints (peak heap stays bounded).
    let tmp_verify = tempfile::tempdir()?;
    {
        let (res, _live_delta, peak_heap) = scale::measure_heap(|| -> Result<Result<()>> {
            let t = cp.table("7:1").unwrap();
            Ok(cp
                .verify_chain_with_budget(&*cat, &t, tmp_verify.path(), 4 << 20)
                .map(|_| ())
                .map_err(exn::Exn::from))
        })?;
        let err = res.expect_err("wide-key singleton replacement must fail rekey range admission");
        assert!(
            err.to_string()
                .contains("reconciled primary-key ranges exceed memory budget"),
            "expected rekey memory budget error, got: {err:#}"
        );
        assert!(
            peak_heap < (12 << 20),
            "rekey admission must keep peak heap bounded, got {peak_heap} B"
        );
    }

    // Part B: Full production Coordinator::recover() path with wide-key
    // singletons whose hex-encoded dictionary exceeds the 64 MiB dict limit
    // (600 files x 60 KiB = 72 MiB raw endpoints -> 144 MiB hex) must reject
    // inside rekey() BEFORE index installation with bounded physical heap.
    let (_dir2, cat2, _cp2, mut c2) = fixture(2)?;
    let big_pad = "w".repeat(60 * 1024);
    let mut big_keys = Vec::with_capacity(600);
    for batch_idx in 0..6u32 {
        for j in 0..100u32 {
            let i = batch_idx * 100 + j;
            let k = format!("{i:04}-{big_pad}");
            c2.insert(row(&k))?;
            big_keys.push(k);
        }
        c2.flush(10 + u64::from(batch_idx) * 10, Crash::None)?;
    }
    let before_snap2 = c2.state().id;
    let big_groups: Vec<Vec<String>> = big_keys.iter().map(|k| vec![k.clone()]).collect();
    let mut next2 = c2.state().successor();
    binpack(&cat2, &mut next2, &big_groups)?;
    let (res2, _live2, peak_heap2) =
        scale::measure_heap(|| -> Result<Result<()>> { Ok(c2.recover().map_err(exn::Exn::from)) })?;
    let err2 = res2.expect_err("oversized wide-key dictionary must fail inside rekey()");
    assert!(
        format!("{err2:?}").contains("reconciled primary-key ranges exceed dictionary limit"),
        "expected rekey dictionary limit error, got: {err2:?}"
    );
    assert_eq!(
        c2.state().id,
        before_snap2,
        "rejected reconciliation must not advance state or install index"
    );
    assert!(
        peak_heap2 < (96 << 20),
        "production recover() rekey rejection must keep peak heap well below 2 GiB, got {peak_heap2} B"
    );
    let _ = rel;
    Ok(())
}

#[test]
fn gc_sweep_distinct_history_and_large_prefix_bound_memory_and_abort_before_delete() -> Result<()> {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    struct CountingDeleteStore {
        inner: Arc<dyn Store>,
        deletes: Arc<AtomicUsize>,
    }
    impl Store for CountingDeleteStore {
        fn root(&self) -> &str {
            self.inner.root()
        }
        fn get(&self, path: &str) -> IcebergResult<bytes::Bytes> {
            self.inner.get(path)
        }
        fn get_bounded(&self, path: &str, limit: usize) -> IcebergResult<bytes::Bytes> {
            self.inner.get_bounded(path, limit)
        }
        fn put(&self, path: &str, bytes: Vec<u8>) -> IcebergResult<()> {
            self.inner.put(path, bytes)
        }
        fn get_with_etag(
            &self,
            path: &str,
            limit: usize,
        ) -> IcebergResult<Option<(bytes::Bytes, ETag)>> {
            self.inner.get_with_etag(path, limit)
        }
        fn put_if_match(&self, path: &str, b: Vec<u8>, etag: &str) -> IcebergResult<ETag> {
            self.inner.put_if_match(path, b, etag)
        }
        fn put_if_none_match(&self, path: &str, b: Vec<u8>) -> IcebergResult<ETag> {
            self.inner.put_if_none_match(path, b)
        }
        fn list_prefix(&self, prefix: &str) -> IcebergResult<Vec<String>> {
            self.inner.list_prefix(prefix)
        }
        fn for_each_prefix(
            &self,
            prefix: &str,
            visit: &mut dyn FnMut(String) -> IcebergResult<()>,
        ) -> IcebergResult<()> {
            self.inner.for_each_prefix(prefix, visit)
        }
        fn delete(&self, path: &str) -> IcebergResult<()> {
            self.deletes.fetch_add(1, Ordering::SeqCst);
            self.inner.delete(path)
        }
    }

    struct SpyCat {
        inner: Arc<LocalFsCatalog>,
        store: Arc<dyn Store>,
    }
    impl IcebergCatalog for SpyCat {
        fn store(&self) -> Arc<dyn Store> {
            self.store.clone()
        }
        fn retention(&self) -> Option<Retention> {
            self.inner.retention()
        }
        fn is_exclusive_local(&self) -> bool {
            self.inner.is_exclusive_local()
        }
        fn metadata(&self) -> IcebergResult<serde_json::Value> {
            self.inner.metadata()
        }
        fn prepare(&self, s: &State) -> IcebergResult<()> {
            self.inner.prepare(s)
        }
        fn load(&self) -> IcebergResult<Option<State>> {
            self.inner.load()
        }
        fn submit(&self, body: &serde_json::Value) -> IcebergResult<()> {
            self.inner.submit(body)
        }
    }

    // Part A: Distinct historical snapshots exceeding reduced GC mark budget
    // must abort safely BEFORE any DELETE.
    let (_dir, cat, cp, mut c) = fixture(2)?;
    let store = cat.store();
    let rel = relation();
    c.insert(row("seed"))?;
    c.flush(10, Crash::None)?;
    let staged = c.plan()?.execute()?;
    c.discard_compaction(staged)?;

    let batch = rel.batch(&[row("r0")])?;
    let parquet_bytes = sorted_parquet(&batch, &[0])?;
    let pad = "d".repeat(120);
    let mut parent = c.state().id;
    let mut cur = c.state().clone();
    // 25 distinct replacement snapshots x 60 distinct ~200B paths = 1,500 distinct
    // paths (> 390 KiB marks + manifest metadata).
    for snap_idx in 0..25u64 {
        let mut next = cur.successor();
        next.lsn = 20 + snap_idx;
        next.files.clear();
        next.stats.clear();
        for f_idx in 1..=60u32 {
            let p = format!(
                "{}/data/distinct-{snap_idx:03}-{f_idx:03}-{pad}.parquet",
                store.root()
            );
            store.put(&p, parquet_bytes.clone())?;
            next.files.insert(
                f_idx,
                DataFile {
                    path: p,
                    size: parquet_bytes.len() as u64,
                    count: 1,
                    first_row: None,
                    snapshot: next.id,
                    sequence: next.sequence,
                    file_sequence_number: Some(next.sequence),
                    lsn: next.lsn,
                    delete: None,
                },
            );
        }
        next.next_file = 60;
        next.allocate(&cat.metadata()?)?;
        cat.commit(parent, &next, "overwrite")?;
        parent = next.id;
        cur = next;
    }

    let deletes = Arc::new(AtomicUsize::new(0));
    let spy_cat = SpyCat {
        inner: cat.clone(),
        store: Arc::new(CountingDeleteStore {
            inner: store.clone(),
            deletes: deletes.clone(),
        }),
    };
    let b = cp.table("7:1").unwrap().binding;
    {
        let err = cp
            .sweep_with_budget(&b, &spy_cat, owner(), 256 << 10, |_| Ok(()))
            .expect_err("distinct history exceeding GC budget must fail closed");
        assert!(err.to_string().contains("budget"), "{err:#}");
    }
    assert_eq!(
        deletes.load(Ordering::SeqCst),
        0,
        "mark budget exhaustion must abort before any DELETE"
    );

    // Part B: Large prefix of abandoned Postberg-owned staging objects exceeding
    // reduced candidate budget must also abort safely BEFORE any DELETE.
    let (_dir2, cat2, cp2, mut c2) = fixture(2)?;
    c2.insert(row("live"))?;
    c2.flush(10, Crash::None)?;
    let discarded = c2.plan()?.execute()?;
    c2.discard_compaction(discarded)?;
    let b2 = cp2.table("7:1").unwrap().binding;
    let prefix2 = format!("{}/data/postberg/", cat2.store().root());
    let first_abandoned = cat2
        .store()
        .list_prefix(&prefix2)?
        .into_iter()
        .next()
        .expect("discarded staging object");
    let lease_token = first_abandoned
        .strip_prefix(&prefix2)
        .unwrap()
        .get(..36)
        .unwrap()
        .to_owned();
    let long_suffix = "p".repeat(120);
    for i in 0..800u32 {
        let p = format!(
            "{}/data/postberg/{lease_token}-{i:04}-{long_suffix}.parquet",
            cat2.store().root()
        );
        cat2.store().put(&p, b"orphan".to_vec())?;
    }
    let deletes2 = Arc::new(AtomicUsize::new(0));
    let spy_cat2 = SpyCat {
        inner: cat2.clone(),
        store: Arc::new(CountingDeleteStore {
            inner: cat2.store(),
            deletes: deletes2.clone(),
        }),
    };
    {
        let err = cp2
            .sweep_with_budget(&b2, &spy_cat2, owner(), 128 << 10, |_| Ok(()))
            .expect_err("oversized orphan prefix must fail closed before DELETE");
        assert!(err.to_string().contains("budget"), "{err:#}");
    }
    assert_eq!(
        deletes2.load(Ordering::SeqCst),
        0,
        "prefix candidate budget exhaustion must abort before any DELETE"
    );
    Ok(())
}

#[test]
fn gc_sweep_issues_zero_allocation_gets_for_live_objects() -> Result<()> {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use bytes::Bytes;

    struct CountingAllocationStore {
        inner: Arc<MemoryStore>,
        allocation_gets: Arc<AtomicUsize>,
    }
    impl Store for CountingAllocationStore {
        fn root(&self) -> &str {
            self.inner.root()
        }
        fn get(&self, path: &str) -> IcebergResult<Bytes> {
            self.inner.get(path)
        }
        fn get_with_etag(&self, path: &str, limit: usize) -> IcebergResult<Option<(Bytes, ETag)>> {
            if path.contains("/allocations/") {
                self.allocation_gets.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.get_with_etag(path, limit)
        }
        fn put(&self, path: &str, bytes: Vec<u8>) -> IcebergResult<()> {
            self.inner.put(path, bytes)
        }
        fn put_if_match(&self, path: &str, b: Vec<u8>, etag: &str) -> IcebergResult<ETag> {
            self.inner.put_if_match(path, b, etag)
        }
        fn put_if_none_match(&self, path: &str, b: Vec<u8>) -> IcebergResult<ETag> {
            self.inner.put_if_none_match(path, b)
        }
        fn list_prefix(&self, prefix: &str) -> IcebergResult<Vec<String>> {
            self.inner.list_prefix(prefix)
        }
        fn delete(&self, path: &str) -> IcebergResult<()> {
            self.inner.delete(path)
        }
    }

    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let inner = Arc::new(MemoryStore::default());
    let allocation_gets = Arc::new(AtomicUsize::new(0));
    let protected: Arc<dyn Store> = Arc::new(CountingAllocationStore {
        inner: inner.clone(),
        allocation_gets: allocation_gets.clone(),
    });
    let cp = Checkpoint::acquire_after_drain(protected, &slot(), 1)?;
    let mut c = managed(
        cat.clone(),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    c.insert(row("seed"))?;
    c.flush(10, Crash::None)?;
    let b = cp.table("7:1").unwrap().binding;
    let store = cat.store();

    // Seed 1,200 live Postberg-prefixed data objects into the current snapshot.
    let rel = relation();
    let batch = rel.batch(&[row("live-row")])?;
    let parquet_bytes = sorted_parquet(&batch, &[0])?;
    let mut next = c.state().successor();
    next.lsn = 20;
    let mut live_paths = Vec::with_capacity(1200);
    for i in 0..1200u32 {
        let token = uuid::Uuid::new_v4().to_string();
        inner.put(
            &format!("{}/allocations/{token}", inner.root()),
            b.table_uuid.as_bytes().to_vec(),
        )?;
        let path = format!("{}/data/postberg/{token}-live-{i:04}.parquet", store.root());
        store.put(&path, parquet_bytes.clone())?;
        next.next_file += 1;
        let id = next.next_file;
        next.files.insert(
            id,
            DataFile {
                path: path.clone(),
                size: parquet_bytes.len() as u64,
                count: 1,
                first_row: None,
                snapshot: next.id,
                sequence: next.sequence,
                file_sequence_number: Some(next.sequence),
                lsn: 20,
                delete: None,
            },
        );
        live_paths.push(path);
    }
    next.allocate(&cat.metadata()?)?;
    cat.commit(c.state().id, &next, "overwrite")?;

    // Plant 2 orphan files sharing a single owned allocation token so the sweep
    // verifies ownership at most once for the orphan token and zero times for live files.
    let orphan_token = uuid::Uuid::new_v4().to_string();
    inner.put(
        &format!("{}/allocations/{orphan_token}", inner.root()),
        b.table_uuid.as_bytes().to_vec(),
    )?;
    let orphan_a = format!("{}/data/postberg/{orphan_token}-a.parquet", store.root());
    let orphan_b = format!("{}/data/postberg/{orphan_token}-b.parquet", store.root());
    store.put(&orphan_a, b"orphan-a".to_vec())?;
    store.put(&orphan_b, b"orphan-b".to_vec())?;

    allocation_gets.store(0, Ordering::SeqCst);
    let deleted = cp.sweep(&b, &*cat, owner(), || Ok(()))?;
    let gets = allocation_gets.load(Ordering::SeqCst);

    assert_eq!(deleted.len(), 2);
    assert!(deleted.contains(&orphan_a));
    assert!(deleted.contains(&orphan_b));
    assert_eq!(
        gets, 1,
        "sweeping 1,200+ live objects must issue 0 allocation GETs for live paths and 1 cached GET for the orphan token, got {gets}"
    );
    for p in &live_paths {
        assert!(store.get(p).is_ok(), "live path {p} must remain intact");
    }
    Ok(())
}

#[test]
fn gc_expires_snapshots_sweeps_orphan_metadata_and_prunes_checkpoint_store() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let protected = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 1)?;
    cp.trust_external_replacements();
    let mut c = managed(
        cat.clone(),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    // Commit 10 distinct batches so snapshots, metadata files, and checkpoint objects accumulate.
    for step in 1..=10u64 {
        c.insert(row(&format!("k{step:02}")))?;
        c.flush(step * 10, Crash::None)?;
    }
    // Compact all small files into a compacted snapshot so historical files become unreferenced
    // once old snapshots expire.
    let ready = c.plan()?.execute()?;
    c.finish(ready, Crash::None)?;
    let b = cp.table("7:1").unwrap().binding;
    let store = cat.store();

    // Verify we have many snapshots, multiple metadata.json files, and accumulated checkpoint
    // files.
    let snaps_before = cat.metadata()?["snapshots"].as_array().unwrap().len();
    assert!(
        snaps_before >= 10,
        "expected >= 10 snapshots, got {snaps_before}"
    );
    let meta_prefix = format!("{}/metadata/", store.root());
    let meta_before: Vec<_> = store
        .list_prefix(&meta_prefix)?
        .into_iter()
        .filter(|p| p.ends_with(".metadata.json"))
        .collect();
    assert!(
        meta_before.len() >= 10,
        "expected >= 10 metadata.json files before GC, got {}",
        meta_before.len()
    );
    let cp_before = protected.list_prefix(protected.root())?.len();
    assert!(
        cp_before > 30,
        "expected accumulated checkpoint objects before pruning, got {cp_before}"
    );

    // Pin the third-newest snapshot with a reader lease and verify expiration honors both
    // `min_snapshots_to_keep` and active reader pins while preserving full ancestry to head.
    let all_snaps = cat.metadata()?["snapshots"].as_array().unwrap().clone();
    let oldest_id = all_snaps[0]["snapshot-id"].as_u64().unwrap();
    let pinned_id = all_snaps[all_snaps.len() - 3]["snapshot-id"]
        .as_u64()
        .unwrap();
    let reader_token = cp.reader(&b, &*cat, pinned_id)?;
    let policy_keep2 = Retention::Postberg {
        exclusion: Exclusion::VerifiedCutover,
        list_delete_granted: true,
        min_snapshots_to_keep: Some(2),
        max_snapshot_age_hours: None,
        max_snapshot_age_ms: None,
    };
    let report1 = cp.gc_table(&b, &*cat, policy_keep2)?;
    assert!(!report1.expired_snapshots.is_empty());
    assert!(report1.expired_snapshots.contains(&oldest_id));
    assert!(
        !report1.expired_snapshots.contains(&pinned_id),
        "reader-pinned snapshot must never be expired"
    );
    let remaining_after_pin: Vec<u64> = cat.metadata()?["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["snapshot-id"].as_u64().unwrap())
        .collect();
    assert_eq!(
        remaining_after_pin.len(),
        3,
        "must keep newest 2 snapshots plus 1 reader-pinned ancestor"
    );
    assert!(remaining_after_pin.contains(&pinned_id));

    // Release reader and run full GC with default retention (keep current head = 1).
    cp.release_reader(reader_token)?;
    let report2 = cp.gc_table(&b, &*cat, owner())?;
    assert!(report2.expired_snapshots.contains(&pinned_id));
    assert!(
        !report1.deleted_objects.is_empty() || !report2.deleted_objects.is_empty(),
        "expired superseded data/manifest objects must be swept"
    );
    assert!(
        report1.deleted_metadata_files > 0 || report2.deleted_metadata_files > 0,
        "stale historical *.metadata.json files must be swept"
    );
    let remaining_snaps = cat.metadata()?["snapshots"].as_array().unwrap().len();
    assert_eq!(remaining_snaps, 1, "only current snapshot should remain");
    let meta_after: Vec<_> = store
        .list_prefix(&meta_prefix)?
        .into_iter()
        .filter(|p| p.ends_with(".metadata.json"))
        .collect();
    assert_eq!(
        meta_after.len(),
        1,
        "only the active metadata.json should remain, got {meta_after:?}"
    );

    // Prune checkpoint store synchronized with the live table catalog.
    let pruned = cp.prune_checkpoint_store(&[(&b, &*cat)])?;
    assert!(pruned > 0, "superseded checkpoint objects must be pruned");
    let cp_after_first = protected.list_prefix(protected.root())?.len();
    assert!(
        cp_after_first < cp_before / 2,
        "checkpoint object count should drop significantly: before={cp_before} after={cp_after_first}"
    );

    // Run additional commit + GC + prune cycles past the 32-batch base-dictionary rollover
    // and verify checkpoint object count stays strictly bounded (never grows unboundedly).
    for step in 11..=35u64 {
        c.insert(row(&format!("k{step:02}")))?;
        c.flush(step * 10, Crash::None)?;
    }
    while c.fits_compaction() {
        let ready2 = c.plan()?.execute()?;
        c.finish(ready2, Crash::None)?;
    }
    let _ = cp.gc_table(&b, &*cat, owner())?;
    let pruned2 = cp.prune_checkpoint_store(&[(&b, &*cat)])?;
    assert!(
        pruned2 > 0,
        "second GC cycle must prune superseded checkpoint objects across base-dictionary rollover"
    );
    let count_prefix = |folder: &str| -> Result<usize> {
        Ok(protected
            .list_prefix(&format!("{}/{folder}/", protected.root()))?
            .len())
    };
    assert_eq!(
        count_prefix("tables")?,
        1,
        "only current table manifest should remain"
    );
    assert_eq!(
        count_prefix("leases")?,
        1,
        "only current lease manifest should remain"
    );
    assert!(
        count_prefix("intents")? <= 2,
        "only current intent manifest plus retained head commit proof should remain, found {}",
        count_prefix("intents")?
    );
    assert!(
        count_prefix("dict")? <= 10,
        "base-dictionary rollover at batch 33 must drop old dict pages, found {}",
        count_prefix("dict")?
    );
    assert!(
        count_prefix("allocations")? <= 4,
        "only allocations still referenced by live table objects should remain, found {}",
        count_prefix("allocations")?
    );

    // Verify current snapshot and pruned checkpoint are 100% readable after cold reopen.
    drop(c);
    drop(cp);
    let cp2 = Checkpoint::acquire_after_drain(protected, &slot(), 2)?;
    let reopened = managed(cat.clone(), cp2, Arc::new(InMemoryPkIndex::default()))?;
    assert_eq!(reopened.live()?.len(), 35);
    let rows = oracle(&cat)?;
    assert_eq!(rows.len(), 35);
    for step in 1..=35u64 {
        assert!(rows.contains_key(&format!("k{step:02}")));
    }
    Ok(())
}

#[test]
fn fenced_writer_gc_table_cannot_expire_snapshots_or_sweep_metadata() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let protected = Arc::new(MemoryStore::default());
    let cp1 = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 1)?;
    let mut c = managed(
        cat.clone(),
        cp1.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    for step in 1..=4u64 {
        c.insert(row(&format!("k{step}")))?;
        c.flush(step * 10, Crash::None)?;
    }
    let b = cp1.table("7:1").unwrap().binding;
    let snaps_before: Vec<u64> = cat.metadata()?["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["snapshot-id"].as_u64().unwrap())
        .collect();
    assert_eq!(snaps_before.len(), 4);

    // Second writer takes over epoch 2 and pins the oldest snapshot.
    let cp2 = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 2)?;
    let _pin = cp2.reader(&b, &*cat, snaps_before[0])?;

    // Stale epoch-1 writer must fail closed BEFORE expiring any snapshot or deleting metadata.
    let err = cp1.gc_table(&b, &*cat, owner()).unwrap_err();
    assert!(
        err.to_string().contains("fenced") || err.to_string().contains("epoch"),
        "expected fencing error, got {err}"
    );
    let snaps_after: Vec<u64> = cat.metadata()?["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["snapshot-id"].as_u64().unwrap())
        .collect();
    assert_eq!(
        snaps_after, snaps_before,
        "fenced writer must not expire any snapshot"
    );
    Ok(())
}

#[test]
fn checkpoint_prune_fences_concurrent_writer_handoff() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let protected = Arc::new(MemoryStore::default());
    let cp1 = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 1)?;
    let mut c = managed(
        cat.clone(),
        cp1.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    for step in 1..=4u64 {
        c.insert(row(&format!("k{step}")))?;
        c.flush(step * 10, Crash::None)?;
    }
    let b = cp1.table("7:1").unwrap().binding;

    // During prune listing, a replacement writer attempting live takeover MUST be blocked
    // by the durable sweep fence so pruning can never delete a replacement writer's manifest.
    let protected_cb = protected.clone();
    let cat_cb = cat.clone();
    let pruned = cp1.prune_checkpoint_store_with_budget(&[(&b, &*cat)], 64 << 20, |root| {
        assert!(root.sweeping.is_some());
        let takeover = Checkpoint::acquire_fenced(protected_cb.clone(), &slot(), 2, None, |_| {
            Ok(cat_cb.clone())
        });
        assert!(
            takeover.is_err(),
            "concurrent live takeover must be blocked while checkpoint prune holds sweep fence"
        );
        Ok(())
    })?;
    assert!(pruned > 0);
    assert!(cp1.root().sweeping.is_none());

    // After pruning releases the fence, cold takeover succeeds cleanly with zero missing objects.
    drop(c);
    drop(cp1);
    let cp2 = Checkpoint::acquire_after_drain(protected, &slot(), 2)?;
    let reopened = managed(cat.clone(), cp2, Arc::new(InMemoryPkIndex::default()))?;
    assert_eq!(reopened.live()?.len(), 4);
    Ok(())
}

#[test]
fn expire_snapshots_preserves_ancestry_branch_retention_and_rejects_malformed_metadata()
-> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let protected = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 1)?;
    cp.trust_external_replacements();
    let mut c = managed(
        cat.clone(),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    c.insert(row("k1"))?;
    c.flush(10, Crash::None)?;
    let s1 = c.state().id;
    c.insert(row("k2"))?;
    c.flush(20, Crash::None)?;
    let s2 = c.state().id;
    let b = cp.table("7:1").unwrap().binding;

    // Commit two trusted external `replace` snapshots after the checkpoint (S3, S4) so S3
    // is an intermediate ancestor between checkpoint S2 and catalog head S4.
    for _ in 0..2 {
        let next = cat.load()?.unwrap().successor();
        foreign(&cat, next, "replace")?;
    }
    let meta_with_ext = cat.metadata()?;
    let snaps: Vec<u64> = meta_with_ext["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["snapshot-id"].as_u64().unwrap())
        .collect();
    assert_eq!(snaps.len(), 4);
    let (s3, s4) = (snaps[2], snaps[3]);

    // Expiring with keep=1 must expire S1 (before checkpoint) while retaining S2 -> S3 -> S4!
    let expired = cp.expire_snapshots(&b, &*cat, owner())?;
    assert_eq!(expired, vec![s1]);
    let remaining: Vec<u64> = cat.metadata()?["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["snapshot-id"].as_u64().unwrap())
        .collect();
    assert_eq!(remaining, vec![s2, s3, s4]);

    // Coordinator::recover must succeed because the full S2 -> S3 -> S4 ancestry survived.
    c.recover()?;
    assert_eq!(c.state().id, s4);

    // Verify branch-level `min-snapshots-to-keep = 2` protects that branch's parent snapshot
    // even when another branch (main) owns a newer global snapshot and policy keeps 1.
    let mut branch_meta = cat.metadata()?;
    branch_meta["refs"]["audit"] = serde_json::json!({
        "type": "branch",
        "snapshot-id": s3,
        "min-snapshots-to-keep": 2
    });
    let (_, branch_protected) = postberg_iceberg::snapshot_retention_graph(&branch_meta, u64::MAX)?;
    assert!(branch_protected.contains(&s3));
    assert!(
        branch_protected.contains(&s2),
        "branch min-snapshots-to-keep=2 must protect parent snapshot s2"
    );

    // Verify malformed historical timestamp-ms fails closed instead of coercing to 0.
    let mut bad_meta = cat.metadata()?;
    bad_meta["snapshots"][0]["timestamp-ms"] = serde_json::json!("not-a-number");
    assert!(
        postberg_iceberg::snapshot_retention_graph(&bad_meta, u64::MAX).is_err(),
        "malformed timestamp-ms must fail closed"
    );
    Ok(())
}

#[test]
fn sweep_metadata_preserves_unrelated_and_inflight_and_local_fs_advances_version() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let protected = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 1)?;
    cp.trust_external_replacements();
    let mut c = managed(
        cat.clone(),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    for step in 1..=3u64 {
        c.insert(row(&format!("k{step}")))?;
        c.flush(step * 10, Crash::None)?;
    }
    let b = cp.table("7:1").unwrap().binding;
    let store = cat.store();

    // Plant:
    // 1. An unrelated operator backup file (`metadata/userbackup.metadata.json`)
    // 2. An in-flight concurrent writer metadata file (`metadata/v999.metadata.json`)
    // 3. A foreign table UUID file (`metadata/v0.metadata.json` replaced with wrong UUID)
    let user_backup = format!("{}/metadata/userbackup.metadata.json", store.root());
    let inflight_next = format!("{}/metadata/v999.metadata.json", store.root());
    let foreign_v0 = format!("{}/metadata/v0.metadata.json", store.root());
    store.put(&user_backup, br#"{"backup":true}"#.to_vec())?;
    let mut future_doc = cat.metadata()?;
    future_doc["last-sequence-number"] = serde_json::json!(999);
    store.put(&inflight_next, serde_json::to_vec(&future_doc)?)?;
    let mut foreign_doc = cat.metadata()?;
    foreign_doc["table-uuid"] = serde_json::json!("00000000-0000-0000-0000-000000000000");
    store.put(&foreign_v0, serde_json::to_vec(&foreign_doc)?)?;

    // Check active metadata location & timestamp BEFORE expiration.
    let (meta_before, loc_before) = cat.metadata_with_location()?;
    let updated_before = meta_before["last-updated-ms"].as_u64().unwrap();

    // Run GC (which expires snapshots and sweeps retired metadata).
    let report = cp.gc_table(&b, &*cat, owner())?;
    assert!(!report.expired_snapshots.is_empty());

    // LocalFsCatalog metadata-only expiration MUST publish a brand-new metadata URI and
    // advance `last-updated-ms` rather than overwriting the active metadata file in place.
    let (meta_after, loc_after) = cat.metadata_with_location()?;
    assert_ne!(
        loc_after, loc_before,
        "metadata-only expiration must publish a fresh metadata location"
    );
    assert!(
        meta_after["last-updated-ms"].as_u64().unwrap() > updated_before,
        "metadata-only expiration must advance last-updated-ms"
    );

    // Unrelated backup, in-flight future version, and foreign-UUID v0 must ALL survive!
    assert!(
        store.get(&user_backup).is_ok(),
        "unrelated userbackup.metadata.json must never be deleted"
    );
    assert!(
        store.get(&inflight_next).is_ok(),
        "in-flight future metadata version must never be deleted"
    );
    assert!(
        store.get(&foreign_v0).is_ok(),
        "foreign-UUID metadata file must never be deleted"
    );
    Ok(())
}

#[test]
fn ambiguous_expiration_blocks_reader_pin_and_drain_until_drained() -> Result<()> {
    struct TimeoutSubmitCatalog {
        inner: Arc<LocalFsCatalog>,
        fail_submit: std::sync::atomic::AtomicBool,
    }
    impl postberg_iceberg::IcebergCatalog for TimeoutSubmitCatalog {
        fn store(&self) -> Arc<dyn Store> {
            self.inner.store()
        }
        fn load(&self) -> postberg_iceberg::Result<Option<postberg_iceberg::State>> {
            self.inner.load()
        }
        fn historical(&self, id: u64) -> postberg_iceberg::Result<Option<postberg_iceberg::State>> {
            self.inner.historical(id)
        }
        fn metadata(&self) -> postberg_iceberg::Result<serde_json::Value> {
            self.inner.metadata()
        }
        fn metadata_with_location(
            &self,
        ) -> postberg_iceberg::Result<(serde_json::Value, Option<String>)> {
            self.inner.metadata_with_location()
        }
        fn prepare(&self, state: &postberg_iceberg::State) -> postberg_iceberg::Result<()> {
            self.inner.prepare(state)
        }
        fn submit(&self, body: &serde_json::Value) -> postberg_iceberg::Result<()> {
            if self.fail_submit.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(exn::Exn::new(postberg_iceberg::IcebergError::new(
                    "simulated catalog submit timeout",
                )));
            }
            self.inner.submit(body)
        }
        fn retention(&self) -> Option<Retention> {
            self.inner.retention()
        }
        fn is_exclusive_local(&self) -> bool {
            self.inner.is_exclusive_local()
        }
    }

    let dir = tempfile::tempdir()?;
    let inner = Arc::new(LocalFsCatalog::new(dir.path())?);
    let cat = Arc::new(TimeoutSubmitCatalog {
        inner: inner.clone(),
        fail_submit: std::sync::atomic::AtomicBool::new(false),
    });
    let protected = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 1)?;
    cp.trust_external_replacements();
    let mut c = managed(
        cat.clone(),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    c.insert(row("k1"))?;
    c.flush(10, Crash::None)?;
    let s1 = c.state().id;
    c.insert(row("k2"))?;
    c.flush(20, Crash::None)?;
    let b = cp.table("7:1").unwrap().binding;

    // Trigger an ambiguous timeout during snapshot expiration.
    cat.fail_submit
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(cp.expire_snapshots(&b, &*cat, owner()).is_err());

    // Reader pinning the ambiguously expiring snapshot MUST be rejected.
    let pin_err = cp.reader(&b, &*cat, s1).unwrap_err();
    assert!(
        pin_err.to_string().contains("pending expiration"),
        "expected pending expiration rejection, got {pin_err}"
    );
    // Drain MUST report unresolved request requiring downstream drain.
    assert!(cp.drain().is_err());
    // Live takeover without drain MUST be blocked.
    assert!(
        Checkpoint::acquire_fenced(protected.clone(), &slot(), 2, None, |_| Ok(cat.clone()))
            .is_err()
    );

    // After explicit operator drain, acquire_after_drain succeeds and clears stale expiration
    // state.
    let cp2 = Checkpoint::acquire_after_drain(protected, &slot(), 2)?;
    assert!(cp2.root().sweeping.is_none());
    let pin_token = cp2.reader(&b, &*cat, s1)?;
    cp2.release_reader(pin_token)?;
    Ok(())
}

#[test]
fn retain_history_honors_postberg_min_snapshots_and_max_age() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let policy = Retention::Postberg {
        exclusion: Exclusion::InceptionExclusion,
        list_delete_granted: true,
        min_snapshots_to_keep: Some(6),
        max_snapshot_age_hours: Some(24),
        max_snapshot_age_ms: None,
    };
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?.governed(Some(policy)));
    let mut c = Coordinator::open(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        3,
    )?;
    // Generate enough metadata size (> 2 MiB) so retain_history activates during flush.
    // Even under metadata pressure, all 6 recent snapshots must be preserved because
    // min_snapshots_to_keep = 6 and max_snapshot_age_hours = 24.
    for step in 1..=6u64 {
        c.insert(row(&format!("k{step}")))?;
        c.flush(step * 10, Crash::None)?;
    }
    let meta = cat.metadata()?;
    let snaps = meta["snapshots"].as_array().unwrap();
    assert_eq!(
        snaps.len(),
        6,
        "retain_history must honor min_snapshots_to_keep=6 and 24h age limit"
    );

    // Also test retain_history directly with an oversized >4 MiB metadata doc (above
    // HEADROOM / 2 = 4 MiB, below HEADROOM = 8 MiB): it must preserve all 6 snapshots
    // under min_snapshots_to_keep=6 & 24h age (not trim to 3).
    let mut large_meta = meta.clone();
    large_meta["properties"]["pad"] = serde_json::json!("x".repeat(4_500_000));
    let mut next = cat.load()?.unwrap().successor();
    next.allocate(&large_meta)?;
    next.expire_policy = policy.retention_policy();
    let req = commit_request(
        &*cat.store(),
        &large_meta,
        current(&large_meta),
        &next,
        "append",
    )?;
    let has_remove = req["updates"]
        .as_array()
        .unwrap()
        .iter()
        .any(|u| u["action"] == "remove-snapshots");
    assert!(
        !has_remove,
        "retain_history must not emit remove-snapshots when all snapshots are protected by policy"
    );

    // If metadata exceeds HEADROOM (8 MiB) while policy protects all snapshots, fail closed.
    let mut huge_meta = meta;
    huge_meta["properties"]["pad"] = serde_json::json!("x".repeat(8_500_000));
    let mut next_huge = cat.load()?.unwrap().successor();
    next_huge.allocate(&huge_meta)?;
    next_huge.expire_policy = policy.retention_policy();
    assert!(
        commit_request(
            &*cat.store(),
            &huge_meta,
            current(&huge_meta),
            &next_huge,
            "append"
        )
        .is_err(),
        "retain_history must fail closed when recovery capacity cannot satisfy retention bounds"
    );
    Ok(())
}

#[test]
fn checkpoint_prune_preserves_own_commit_proofs_for_retained_snapshots() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let protected = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 1)?;
    cp.trust_external_replacements();
    let mut c = managed(
        cat.clone(),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    c.insert(row("k1"))?;
    c.flush(10, Crash::None)?;
    let s1 = c.state().id;
    let b = cp.table("7:1").unwrap().binding;
    let pin = cp.reader(&b, &*cat, s1)?;

    // Commit S2 while S1 is pinned, run table GC and full checkpoint pruning.
    c.insert(row("k2"))?;
    c.flush(20, Crash::None)?;
    let _ = cp.gc_table(&b, &*cat, owner())?;
    let _ = cp.prune_checkpoint_store(&[(&b, &*cat)])?;

    // Both S1 and S2 remain in catalog metadata AND S2's completed intent JSON + dict
    // proofs must survive pruning so cold recovery / own-commit verification succeeds.
    let meta = cat.metadata()?;
    let snaps: Vec<u64> = meta["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["snapshot-id"].as_u64().unwrap())
        .collect();
    assert_eq!(snaps.len(), 2);
    let s2_snap = &meta["snapshots"][1];
    let s2_intent = s2_snap["summary"]["postberg.intent_id"].as_str().unwrap();
    assert!(
        protected
            .get(&format!("{}/intents/{s2_intent}.json", protected.root()))
            .is_ok(),
        "completed intent proof for retained snapshot S2 must survive checkpoint pruning"
    );
    cp.release_reader(pin)?;
    Ok(())
}
