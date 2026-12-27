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

//! Physical oracle and recovery gates. Decode the OCF bytes directly and
//! intentionally remove all optional snapshot caches before cold restarts.
use std::sync::Arc;

use postberg_engine::EngineError;

type Result<T = ()> = std::result::Result<T, exn::Exn>;
use postberg_engine::Coordinator;
use postberg_engine::Crash;
use postberg_engine::checkpoint::*;
use postberg_iceberg::IcebergCatalog;
use postberg_iceberg::LocalFsCatalog;
use postberg_iceberg::MemoryStore;
use postberg_iceberg::read_parquet;
use postberg_iceberg::read_raw_table_state;
use postberg_index::EncodedPk;
use postberg_index::InMemoryPkIndex;
use postberg_index::LsmPkIndex;
use postberg_index::PkIndex;
use postberg_pg::Event;
use postberg_pg::PgValue as V;
use serde_json::json;

mod common;
use common::*;

#[test]
fn physical_manifest_order_independent_sequences_and_removals() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let mut c = Coordinator::open(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        3,
    )?;
    let payload = "a".repeat(1 << 20);
    for n in (0..10).rev() {
        c.insert(vec![text(&n.to_string()), text(&payload)])?;
    }
    c.flush(10, Crash::None)?;
    let store = cat.store();
    let meta = cat.metadata()?;
    let mut foreign = meta.clone();
    foreign["snapshots"][0]["summary"] = json!({"operation":"append"});
    let raw = read_raw_table_state(&*store, &foreign, "main")?.unwrap();
    assert_eq!(raw.files[&2].first_row, Some(8));
    assert_eq!(raw.files.len(), 2);
    let snap = &meta["snapshots"][0];
    let list = records(&*store, &snap["manifest-list"])?;
    let entries = records(&*store, &list[0]["manifest_path"])?;
    assert_eq!(entries.len(), 2);
    let mut inherited = list[0]["first_row_id"].as_u64().unwrap();
    for e in &entries {
        assert_eq!(e["status"], 1);
        let f = &e["data_file"];
        assert!(f["first_row_id"].is_null());
        let bytes = store.get(f["file_path"].as_str().unwrap())?;
        for b in read_parquet(bytes)? {
            for i in 0..b.num_rows() {
                assert_eq!(relation().row(&b, i)?[0], text(&inherited.to_string()));
                inherited += 1;
            }
        }
    }
    assert_eq!(inherited, 10);
    c.delete(&row("0"))?;
    c.flush(20, Crash::None)?;
    // Model a rewritten file with older data than its physical file.
    let mut imported = c.state().successor();
    imported.files.get_mut(&1).unwrap().file_sequence_number = Some(2);
    cat.commit(c.state().id, &imported, "replace")?;
    c.recover()?;
    c.truncate();
    c.flush(30, Crash::None)?;
    let meta = cat.metadata()?;
    let snap = meta["snapshots"].as_array().unwrap().last().unwrap();
    let list = records(&*store, &snap["manifest-list"])?;
    assert_eq!(list.len(), 2);
    for m in list {
        let data = m["content"] == 0;
        assert_eq!(m["deleted_rows_count"], if data { 10 } else { 1 });
        assert_eq!(m["deleted_files_count"], if data { 2 } else { 1 });
        assert_eq!(m["added_files_count"], 0);
        for (i, e) in records(&*store, &m["manifest_path"])?.iter().enumerate() {
            assert_eq!(e["status"], 2);
            assert_eq!(e["snapshot_id"], snap["snapshot-id"]);
            if data {
                assert_eq!(e["sequence_number"], 1);
                assert_eq!(e["file_sequence_number"], if i == 0 { 2 } else { 1 });
                assert_eq!(e["data_file"]["first_row_id"], if i == 0 { 0 } else { 8 });
            } else {
                assert_eq!(e["sequence_number"], 2);
                assert_eq!(e["file_sequence_number"], 2);
            }
        }
    }
    assert!(
        read_raw_table_state(&*store, &meta, "main")?
            .unwrap()
            .files
            .is_empty()
    );
    Ok(())
}

#[test]
fn recovery_after_lease_prepare_post_and_index_without_local_disk() -> Result<()> {
    for fault in [
        Crash::AfterLease,
        Crash::BeforeCatalog,
        Crash::AfterCatalog,
        Crash::AfterIndex,
        Crash::None,
    ] {
        let dir = tempfile::tempdir()?;
        let cat = Arc::new(LocalFsCatalog::new(dir.path().join("table"))?);
        let nvme = dir.path().join("nvme");
        let protected = Arc::new(MemoryStore::default());
        let expected;
        {
            let cp = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 1)?;
            assert_eq!(cp.advance_gc_epoch()?.gc_epoch, 1);
            let mut c = managed(cat.clone(), cp.clone(), Arc::new(LsmPkIndex::open(&nvme)?))?;
            c.insert(row("p"))?;
            c.flush(10, Crash::None)?;
            cp.checkpoint_only(10, [("7:1".into(), 1)].into())?;
            c.update(vec![text("p"), text("replacement")], None, false)?;
            assert_eq!(c.flush(20, fault).is_err(), fault != Crash::None);
            let binding = cp.table("7:1").unwrap().binding;
            let pending = cp.pending(&binding)?;
            expected = pending.as_ref().map(|p| p.proposed_snapshot_id);
            if fault == Crash::BeforeCatalog {
                assert_eq!(
                    pending.unwrap().exact_replayable_commit_request["requirements"]
                        .as_array()
                        .unwrap()
                        .len(),
                    7
                );
                assert_eq!(cat.metadata()?["snapshots"].as_array().unwrap().len(), 1);
            }
            assert_eq!(cp.root().checkpointed_lsn, 10);
        }
        std::fs::remove_dir_all(&nvme)?;
        let store = cat.store();
        for path in store.list_prefix(&format!("{}/metadata/", store.root()))? {
            if path.ends_with(".state.json") {
                store.delete(&path)?;
            }
        }
        let cp = Checkpoint::acquire_after_drain(protected, &slot(), 2)?;
        let index = Arc::new(LsmPkIndex::open(&nvme)?);
        let mut c = managed(cat.clone(), cp.clone(), index.clone())?;
        if fault == Crash::AfterLease {
            assert_eq!(c.acknowledged(), 10);
            c.update(vec![text("p"), text("replacement")], None, false)?;
            c.flush(20, Crash::None)?;
        }
        if let Some(id) = expected {
            assert_eq!(c.state().id, id);
        }
        assert_eq!(index.cursor(7)?.snapshot, c.state().id);
        assert_eq!(c.state().sequence, 2);
        assert_eq!(
            c.live()?[&EncodedPk::default().utf8("p")][1],
            text("replacement")
        );
        assert_eq!(
            cp.checkpoint_only(20, [("7:1".into(), 2)].into())?
                .checkpointed_lsn,
            20
        );
        assert!(cp.pending(&cp.table("7:1").unwrap().binding)?.is_none());
    }
    Ok(())
}
#[test]
fn spilled_overlay_old_toast_key_and_reversed_upload_completion() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path().join("table"))?);
    let cp = Checkpoint::acquire_after_drain(Arc::new(MemoryStore::default()), &slot(), 1)?;
    let mut c = managed(cat.clone(), cp, Arc::new(InMemoryPkIndex::default()))?;
    c.configure_spill(&dir.path().join("spool"), 128)?;
    c.begin_commit(1, 10);
    c.insert(row("p"))?;
    c.update(
        vec![V::Unchanged, V::Unchanged],
        Some(&vec![text("p"), V::Null]),
        true,
    )?;
    let runs = 3;
    for _ in 0..runs {
        c.update(vec![text("p"), V::Text("x".repeat(1 << 20))], None, false)?;
    }
    c.update(vec![text("p"), V::Unchanged], None, false)?;
    c.delete(&row("p"))?;
    assert!(
        c.update(vec![text("p"), V::Unchanged], None, false)
            .is_err()
    );
    c.insert(row("q"))?;
    let first = c.freeze(10)?;
    c.begin_commit(2, 20);
    c.update(
        vec![text("r"), V::Unchanged],
        Some(&vec![text("q"), V::Null]),
        true,
    )?;
    let second = c.freeze(20)?;
    let ready = second.execute(Crash::None)?;
    assert_eq!(c.published_batch_id(), 0);
    assert!(cat.metadata()?["snapshots"].as_array().unwrap().is_empty());
    c.publish_uploaded(first.execute(Crash::None)?, Crash::None)?;
    assert_eq!(c.live()?.into_values().collect::<Vec<_>>(), [row("q")]);
    c.publish_uploaded(ready, Crash::None)?;
    assert_eq!(c.live()?.into_values().collect::<Vec<_>>(), [row("r")]);
    let mut ddl = relation();
    ddl.columns.pop();
    assert!(c.apply(Event::Relation(ddl)).is_err());
    c.truncate();
    assert!(
        c.update(vec![text("r"), V::Unchanged], None, false)
            .is_err()
    );
    c.flush(30, Crash::None)?;
    assert_eq!(c.state().reset_generation, 1);
    assert!(c.live()?.is_empty());
    Ok(())
}

#[test]
fn recover_prepared_initial_snapshot_without_copy_or_decoder_cache() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let protected = Arc::new(MemoryStore::default());
    {
        let cp = Checkpoint::acquire_after_drain(protected.clone(), &slot(), 1)?;
        let mut c = managed(cat.clone(), cp, Arc::new(InMemoryPkIndex::default()))?;
        c.insert(row("bootstrap"))?;
        assert!(c.flush(10, Crash::BeforeCatalog).is_err());
    }
    let cp = Checkpoint::acquire_after_drain(protected, &slot(), 2)?;
    let c = Coordinator::open_managed(
        cat,
        Arc::new(InMemoryPkIndex::default()),
        None,
        "slot",
        3,
        cp,
        binding(),
    )?;
    assert_eq!(c.acknowledged(), 10);
    assert_eq!(
        c.live()?.into_values().collect::<Vec<_>>(),
        [row("bootstrap")]
    );
    Ok(())
}

#[test]
fn empty_bootstrap_resets_index_and_missing_cache_rebuilds_ids() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for bound in [false, true] {
        let base = dir.path().join(bound.to_string());
        let cat = Arc::new(LocalFsCatalog::new(base.join("table"))?);
        let idx = Arc::new(LsmPkIndex::open(base.join("index"))?);
        let pk = EncodedPk::default().utf8("p");
        idx.apply_batch(
            7,
            &[postberg_index::IndexOp::Put(
                pk.clone(),
                postberg_index::RowLocation {
                    file_id: 1,
                    row_pos: 0,
                    commit_lsn: 1,
                },
            )],
            Default::default(),
            false,
        )?;
        let mut c = if bound {
            let cp = Checkpoint::acquire_after_drain(Arc::new(MemoryStore::default()), &slot(), 1)?;
            managed(cat.clone(), cp, idx.clone())?
        } else {
            Coordinator::open(cat.clone(), idx.clone(), Some(relation()), "slot", 3)?
        };
        assert_eq!(idx.get_batch(7, std::slice::from_ref(&pk))?, [None]);
        assert_eq!(idx.cursor(7)?, Default::default());
        c.insert(row("p"))?;
        c.flush(10, Crash::None)?;
        assert_eq!(c.live()?.len(), 1);
        if bound {
            std::fs::write(base.join("table/metadata/version-hint.text"), "0")?;
            assert!(c.recover().is_err());
            continue;
        }
        let ready = c.plan()?.execute()?;
        c.finish(ready, Crash::None)?;
        assert_eq!(
            idx.get_batch(7, std::slice::from_ref(&pk))?[0]
                .unwrap()
                .file_id,
            2
        );
        let cache = cat.metadata()?["snapshots"][1]["summary"]["postberg.state"]
            .as_str()
            .unwrap()
            .to_string();
        cat.store().delete(&cache)?;
        drop(c);
        let mut c = Coordinator::open(cat.clone(), idx.clone(), None, "slot", 3)?;
        assert_eq!(idx.get_batch(7, &[pk])?[0].unwrap().file_id, 1);
        c.delete(&row("p"))?;
        c.flush(20, Crash::None)?;
        assert!(c.live()?.is_empty());
    }
    Ok(())
}

#[test]
fn corrupt_manifest_and_swapped_puffin_descriptor_fail_closed() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let mut c = Coordinator::open(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        3,
    )?;
    let initial = cat.metadata()?;
    assert!(initial["last-updated-ms"].is_u64());
    assert_eq!(initial["next-row-id"], 0);
    for (key, end) in [("p", 10), ("q", 20)] {
        c.insert(row(key))?;
        c.flush(end, Crash::None)?;
    }
    for key in ["p", "q"] {
        c.delete(&row(key))?;
    }
    c.flush(30, Crash::None)?;
    let store = cat.store();
    let meta = cat.metadata()?;
    for field in [
        "next-row-id",
        "last-sequence-number",
        "last-column-id",
        "default-spec-id",
        "last-partition-id",
        "default-sort-order-id",
    ] {
        let mut damaged = meta.clone();
        damaged.as_object_mut().unwrap().remove(field);
        assert!(read_raw_table_state(&*store, &damaged, "main").is_err());
        assert!(
            postberg_iceberg::commit_request(
                &*store,
                &damaged,
                c.state().id,
                &c.state().successor(),
                "replace"
            )
            .is_err()
        );
    }
    let mut missing = c.state().successor();
    missing.files.get_mut(&1).unwrap().file_sequence_number = None;
    assert!(
        postberg_iceberg::commit_request(&*store, &meta, c.state().id, &missing, "replace")
            .is_err()
    );
    let list = records(&*store, &meta["snapshots"][2]["manifest-list"])?;
    for m in list {
        let path = m["manifest_path"].as_str().unwrap();
        let data = store.get(path)?;
        store.put(path, data[..data.len() - 1].into())?;
        assert!(read_raw_table_state(&*store, &meta, "main").is_err());
        store.put(path, data.to_vec())?;
    }
    let a = c.state().files[&1].delete.as_ref().unwrap();
    let b = c.state().files[&2].delete.as_ref().unwrap();
    assert_eq!(a.path, b.path);
    let mut object = store.get(&a.path)?.to_vec();
    let pa = c.state().files[&1].path.as_bytes();
    let pb = c.state().files[&2].path.as_bytes();
    let x = object.windows(pa.len()).position(|v| v == pa).unwrap();
    let y = object.windows(pb.len()).position(|v| v == pb).unwrap();
    object[x..x + pa.len()].copy_from_slice(pb);
    object[y..y + pb.len()].copy_from_slice(pa);
    store.put(&a.path, object)?;
    assert!(read_raw_table_state(&*store, &meta, "main").is_err());
    assert!(c.live().is_err());
    Ok(())
}
#[test]
fn missed_compaction_move_aborts_before_publication() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let idx = Arc::new(InMemoryPkIndex::default());
    let mut c = Coordinator::open(cat.clone(), idx.clone(), Some(relation()), "slot", 3)?;
    c.insert(row("p"))?;
    c.flush(10, Crash::None)?;
    let ready = c.plan()?.execute()?;
    let before = idx.cursor(7)?;
    idx.apply_batch(
        7,
        &[postberg_index::IndexOp::Delete(
            EncodedPk::default().utf8("p"),
        )],
        before,
        false,
    )?;
    assert!(c.finish(ready, Crash::None).is_err());
    assert_eq!(idx.cursor(7)?, before);
    assert_eq!(cat.metadata()?["current-snapshot-id"], before.snapshot);
    Ok(())
}

#[test]
fn sharded_manifests_and_pre_upgrade_null_lineage() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let mut c = Coordinator::open(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        2,
    )?;
    for (key, end) in [("p", 10), ("q", 20)] {
        c.insert(row(key))?;
        c.flush(end, Crash::None)?;
    }
    for key in ["p", "q"] {
        c.delete(&row(key))?;
    }
    c.flush(30, Crash::None)?;
    let store = cat.store();
    let mut meta = cat.metadata()?;
    meta["format-version"] = json!(3);
    meta["next-row-id"] = json!(0);
    let upgraded = read_raw_table_state(&*store, &meta, "main")?.unwrap();
    assert_eq!(upgraded.first_row, None);
    assert_eq!(upgraded.files.len(), 2);
    assert!(
        upgraded
            .files
            .values()
            .all(|f| f.first_row.is_none() && f.delete.as_ref().unwrap().length == 0)
    );
    assert_eq!(upgraded.masks.len(), 2);
    let err = postberg_iceberg::commit_request(
        &*store,
        &meta,
        upgraded.id,
        &upgraded.successor(),
        "replace",
    )
    .unwrap_err();
    assert!(err.to_string().contains("M2-B migration"));
    let mut next = c.state().successor();
    for id in 3..=2050 {
        let mut file = next.files[&1].clone();
        file.path = format!("{}/data/{id}", store.root());
        file.delete = None;
        next.files.insert(id, file);
    }
    cat.commit(c.state().id, &next, "replace")?;
    let meta = cat.metadata()?;
    let list = records(&*store, &meta["snapshots"][3]["manifest-list"])?;
    assert_eq!(list.iter().filter(|m| m["content"] == 0).count(), 3);
    assert!(
        list.iter()
            .all(|m| m["existing_files_count"].as_u64().unwrap() <= 1024)
    );
    assert_eq!(
        read_raw_table_state(&*store, &meta, "main")?
            .unwrap()
            .files
            .len(),
        2050
    );
    Ok(())
}

#[test]
fn oversized_publication_rejected_before_lease_or_staging() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let cp = Checkpoint::acquire_after_drain(Arc::new(MemoryStore::default()), &slot(), 1)?;
    let mut c = managed(
        cat.clone(),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    c.configure_spill(dir.path(), 1 << 20)?;
    let before = cp.root().checkpoint_version;
    let prefix = format!("{}/data/", cat.store().root());
    for i in 0..550 {
        c.insert(row(&format!("{i:04}{}", "x".repeat(62000))))?;
    }
    let upload = c.freeze(10)?;
    let Err(err) = upload.execute(Crash::None) else {
        panic!("oversized publication admitted")
    };
    assert!(err.to_string().contains("atomic index"));
    assert_eq!(cp.root().checkpoint_version, before);
    assert!(cat.store().list_prefix(&prefix)?.is_empty());
    Ok(())
}

#[test]
fn compaction_preserves_shared_v2_mask_before_cold_managed_reopen() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let nvme = dir.path().join("index");
    let cat = Arc::new(LocalFsCatalog::new(dir.path().join("table"))?);
    let protected = Arc::new(MemoryStore::default());
    let open = |epoch| -> Result<Coordinator> {
        Ok(Coordinator::open_managed(
            cat.clone(),
            Arc::new(LsmPkIndex::open(&nvme)?),
            (epoch == 1).then(relation),
            "slot",
            2,
            Checkpoint::acquire_after_drain(protected.clone(), &slot(), epoch)?,
            binding(),
        )?)
    };
    let mut c = open(1)?;
    for key in ["a", "a_dead", "c", "d", "e"] {
        c.insert(row(key))?;
    }
    c.flush(10, Crash::None)?;
    let plan = c.plan()?;
    for key in ["b", "b_dead"] {
        c.insert(row(key))?;
    }
    c.flush(30, Crash::None)?;
    c.delete(&row("a_dead"))?;
    c.delete(&row("b_dead"))?;
    c.flush(40, Crash::None)?;
    let shared = c.state().files[&1].delete.as_ref().unwrap().path.clone();
    assert_eq!(shared, c.state().files[&2].delete.as_ref().unwrap().path);
    let store = cat.store();
    assert_eq!(
        postberg_iceberg::read_positions(store.get(&shared)?)?.len(),
        2
    );
    c.finish(plan.execute()?, Crash::None)?;
    assert!(!c.state().files.contains_key(&1));
    let survivor = &c.state().files[&2];
    let masks =
        postberg_iceberg::read_positions(store.get(&survivor.delete.as_ref().unwrap().path)?)?;
    assert_eq!(survivor.delete.as_ref().unwrap().path, shared);
    assert_eq!(masks.len(), 2);
    assert!(masks[&survivor.path].contains(1));
    c.checkpoint()
        .unwrap()
        .checkpoint_only(40, [(c.binding_id(), c.published_batch_id())].into())?;
    drop(c);
    std::fs::remove_dir_all(&nvme)?;
    let cold = open(2)?;
    assert_eq!(cold.acknowledged(), 40);
    assert_eq!(
        cold.live()?.into_values().collect::<Vec<_>>(),
        [row("a"), row("b"), row("c"), row("d"), row("e")]
    );
    Ok(())
}

#[test]
fn descriptor_limit_applies_before_manifest_publication() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let mut c = Coordinator::open(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        2,
    )?;
    c.insert(row("a"))?;
    c.flush(10, Crash::None)?;
    let mut next = c.state().successor();
    for id in 2..=36000 {
        let mut file = next.files[&1].clone();
        file.path = format!("{id}{}", "x".repeat(480));
        next.files.insert(id, file);
    }
    assert!(
        cat.commit(c.state().id, &next, "append")
            .unwrap_err()
            .to_string()
            .contains("descriptor capacity")
    );
    assert_eq!(cat.metadata()?["current-snapshot-id"], c.state().id);
    Ok(())
}

#[test]
fn long_history_expires_in_parent_cas_and_survives_cold_recovery() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let store = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
    let mut c = managed(
        cat.clone(),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    c.insert(row("base"))?;
    c.flush(10, Crash::None)?;
    let parent = c.state().id;
    let mut meta = cat.metadata()?;
    // Seed more than the former ceiling with a long chain, keeping
    // the real head, a tagged ancestor and one live physical file.
    let mut ancestor = meta["snapshots"][0].clone();
    ancestor["summary"]["postberg.relation"] = json!("x".repeat(1600));
    let mut snapshots = Vec::new();
    let mut log = Vec::new();
    for n in 1..=4000 {
        ancestor["snapshot-id"] = json!(n);
        ancestor["sequence-number"] = json!(n);
        ancestor["timestamp-ms"] = json!(n);
        if n > 1 {
            ancestor["parent-snapshot-id"] = json!(n - 1);
        }
        snapshots.push(ancestor.clone());
        log.push(json!({"snapshot-id":n,"timestamp-ms":n}));
    }
    let mut head = meta["snapshots"][0].clone();
    head["sequence-number"] = json!(4001);
    head["parent-snapshot-id"] = json!(4000);
    snapshots.push(head);
    log.push(meta["snapshot-log"][0].clone());
    meta["snapshots"] = json!(snapshots);
    meta["snapshot-log"] = json!(log);
    meta["last-sequence-number"] = json!(4001);
    meta["refs"]["anchor"] = json!({"snapshot-id":1,"type":"tag"});
    let bytes = serde_json::to_vec(&meta)?;
    assert!(bytes.len() > 8 << 20 && bytes.len() < 16 << 20);
    // Drive the real catalog stage and install at this sequence, then
    // continue publishing from its retained metadata.
    let path = dir.path().join("metadata/v1.metadata.json");
    std::fs::write(&path, bytes)?;
    let mut state = c.state().clone();
    state.sequence = 4001;
    for _ in 0..4 {
        let next = state.successor();
        cat.commit(state.id, &next, "append")?;
        state = next;
    }
    let meta = cat.metadata()?;
    let snaps = meta["snapshots"].as_array().unwrap();
    // Default retention keeps the 128-snapshot incremental window + tagged anchor + 4 new commits
    // while shrinking the 4000-snapshot (>8 MiB) metadata well below HEADROOM.
    assert!(
        snaps.len() >= 128 && snaps.len() < 140 && snaps.iter().any(|s| s["snapshot-id"] == parent),
        "unexpected retained snapshot count {}",
        snaps.len()
    );
    assert!(snaps.iter().any(|s| s["snapshot-id"] == 1));
    assert!(serde_json::to_vec(&meta)?.len() < (4 << 20));
    assert_eq!(
        meta["snapshot-log"].as_array().unwrap().len(),
        snaps.len() - 1
    );
    let cold = LocalFsCatalog::new(dir.path())?;
    assert_eq!(cold.load()?.unwrap().id, state.id);
    assert_eq!(
        read_raw_table_state(&*cold.store(), &cold.metadata()?, "main")?
            .unwrap()
            .files
            .len(),
        1
    );
    Ok(())
}
#[test]
fn reversed_jumbo_uploads_release_staging() -> Result<()> {
    use std::time::Duration;

    use postberg_engine::Credits;
    use postberg_engine::SpillPool;

    // Isolate the process ledger from other tests and bound a regression
    // that parks forever waiting for the already completed successor.
    if std::env::var_os("POSTBERG_REVERSED_CHILD").is_none() {
        let status = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "reversed_jumbo_uploads_release_staging",
                "--nocapture",
            ])
            .env("POSTBERG_REVERSED_CHILD", "1")
            .status()?;
        exn::ensure!(
            status.success(),
            EngineError::new("reversed upload child failed")
        );
        return Ok(());
    }
    const ROWS: i32 = 330_000;
    const WIDTH: usize = 63 << 20;
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path().join("table"))?);
    let cp = Checkpoint::acquire_after_drain(Arc::new(MemoryStore::default()), &slot(), 1)?;
    let mut rel = relation();
    rel.columns[0].oid = 23;
    rel.columns[1].oid = 17;
    let mut c = Coordinator::open_managed(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(rel),
        "slot",
        3,
        cp.clone(),
        binding(),
    )?;
    c.use_spill_pool(SpillPool::new(dir.path())?, 8 << 20);
    let mut freeze = |seq: u64| -> Result<_> {
        c.begin_commit(seq, seq * 10);
        for id in 0..ROWS {
            let bytes = if id == 0 {
                vec![seq as u8; WIDTH]
            } else {
                vec![]
            };
            c.insert(vec![V::I32(id + (seq as i32 - 1) * ROWS), V::Bytes(bytes)])?;
        }
        Ok(c.freeze(seq * 10)?)
    };
    let first = freeze(1)?;
    let second = freeze(2)?;
    let before = Credits::available();
    let ready = second.execute(Crash::None)?;
    assert!(before - Credits::available() < 64 << 20);
    assert_eq!(c.published_batch_id(), 0);
    let (send, receive) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        let _ = send.send(first.execute(Crash::None));
    });
    let prior = receive.recv_timeout(Duration::from_secs(180))??;
    handle.join().unwrap();
    c.publish_uploaded(prior, Crash::None)?;
    assert_eq!((c.published_batch_id(), c.acknowledged()), (1, 10));
    c.publish_uploaded(ready, Crash::None)?;
    assert_eq!((c.published_batch_id(), c.acknowledged()), (2, 20));
    let meta = cat.metadata()?;
    let snapshots = meta["snapshots"].as_array().unwrap();
    assert_eq!(snapshots.len(), 2);
    assert_eq!(
        snapshots[1]["parent-snapshot-id"],
        snapshots[0]["snapshot-id"]
    );
    let rows = c.live()?;
    assert_eq!(rows.len(), 2 * ROWS as usize);
    for (id, row) in (0..2 * ROWS).zip(rows.values()) {
        let [V::I32(key), V::Bytes(bytes)] = row.as_slice() else {
            panic!("missing binary row")
        };
        assert_eq!(*key, id);
        assert_eq!(bytes.len(), if id % ROWS == 0 { WIDTH } else { 0 });
        assert!(bytes.iter().all(|&b| b == 1 + (id / ROWS) as u8));
    }
    eprintln!(
        "reversed uploads=2 x 330000 keys, jumbo=63 MiB each, ordered snapshots=2, exact rows=660000"
    );
    Ok(())
}

#[test]
fn staged_toast_survives_overlay_release_before_install() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let mut c = Coordinator::open(
        cat,
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        3,
    )?;
    c.insert(row("deleted"))?;
    c.flush(10, Crash::None)?;
    c.delete(&row("deleted"))?;
    c.insert(row("pending"))?;
    let staged = c.freeze(20)?.execute(Crash::None)?;
    assert!(
        c.update(vec![text("deleted"), V::Unchanged], None, false)
            .is_err()
    );
    c.update(
        vec![text("moved"), V::Unchanged],
        Some(&vec![text("pending"), V::Null]),
        true,
    )?;
    c.publish_uploaded(staged, Crash::None)?;
    c.flush(30, Crash::None)?;
    assert_eq!(c.live()?.into_values().collect::<Vec<_>>(), [row("moved")]);
    Ok(())
}

#[test]
fn committed_toast_uses_successor_before_flight_install() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let index = Arc::new(LsmPkIndex::open(dir.path().join("index"))?);
    let mut c = Coordinator::open(
        Arc::new(LocalFsCatalog::new(dir.path().join("table"))?),
        index.clone(),
        Some(relation()),
        "slot",
        3,
    )?;
    c.insert(row("deleted"))?;
    c.insert(row("updated"))?;
    c.flush(10, Crash::None)?;
    c.delete(&row("deleted"))?;
    c.update(vec![text("updated"), text("successor")], None, false)?;
    let installed = c.dispatch(20)?.run()?;
    assert_eq!(index.committed_lsn(c.relation().id)?, 20);
    assert_eq!(c.acknowledged(), 10);
    assert!(
        c.update(vec![text("deleted"), V::Unchanged], None, false)
            .is_err()
    );
    c.update(vec![text("updated"), V::Unchanged], None, false)?;
    c.install(installed)?;
    c.flush(30, Crash::None)?;
    assert_eq!(
        c.live()?.into_values().collect::<Vec<_>>(),
        [vec![text("updated"), text("successor")]]
    );
    Ok(())
}

#[test]
fn streaming_initial_bootstrap_scales_past_old_256_mib_index_and_128_mib_copy_caps() -> Result<()> {
    use postberg_pg::Column;
    use postberg_pg::Relation;
    let dir = tempfile::tempdir()?;
    let spool = dir.path().join("spool");
    std::fs::create_dir_all(&spool)?;
    let catalog = Arc::new(LocalFsCatalog::new(dir.path().join("table"))?);
    let index = Arc::new(LsmPkIndex::open(dir.path().join("index"))?);
    let rel = Relation {
        id: 99,
        name: "big_bootstrap".into(),
        namespace: "public".into(),
        identity: b'd',
        columns: vec![
            Column {
                id: 1,
                name: "id".into(),
                oid: 23,
                typmod: -1,
                key: true,
                attnum: 0,
                initial_default: None,
            },
            Column {
                id: 2,
                name: "payload".into(),
                oid: 25,
                typmod: -1,
                key: false,
                attnum: 0,
                initial_default: None,
            },
        ],
        attnum_field_ids: Default::default(),
        relfilenode: None,
        pk_attnums: Vec::new(),
    };
    let mut c = Coordinator::open(catalog.clone(), index.clone(), Some(rel), "slot", 3)?;
    c.configure_spill(&spool, 4 << 20)?;

    // 360,000 rows would require >288 MiB under the old 256 MiB atomic index working-set
    // cap (360,000 * ~800 B). Streaming bootstrap chunks Parquet + external sorted PK runs
    // cleanly within a tight chunk budget and commits one atomic Iceberg snapshot.
    let total_rows = 360_000i32;
    let mut writer = c.begin_bootstrap(100)?.with_chunk_limits(4 << 20, 45_000);
    for id in 0..total_rows {
        writer.push_row(vec![V::I32(id), V::Text("payload".into())])?;
    }
    let written = writer.finish(Crash::None)?;
    assert_eq!(written, total_rows as u64);
    assert_ne!(c.state().id, 0);
    assert_eq!(c.acknowledged(), 100);
    assert!(
        c.state().files.len() >= 8,
        "expected multiple streamed Parquet slices, got {}",
        c.state().files.len()
    );
    let sum_counts: u64 = c.state().files.values().map(|f| f.count).sum();
    assert_eq!(sum_counts, total_rows as u64);

    // Spot-check PK index lookups across the first, middle, and final streamed slices.
    let probes = [
        EncodedPk::default().i32(0),
        EncodedPk::default().i32(180_000),
        EncodedPk::default().i32(total_rows - 1),
    ];
    let locs = index.get_batch(99, &probes)?;
    assert!(locs.iter().all(Option::is_some));

    // Verify spool_dir has zero leftover `.postberg-tmp-*` directories after bootstrap completion.
    let leftovers: Vec<_> = std::fs::read_dir(&spool)?
        .filter_map(|e| e.ok())
        .map(|e| e.file_name())
        .collect();
    assert!(leftovers.is_empty(), "leftover spool dirs: {leftovers:?}");
    Ok(())
}

#[test]
fn bootstrap_rejects_oversized_pk_cross_chunk_duplicates_and_enforces_spool_quota() -> Result<()> {
    use postberg_engine::admission::SpoolLimits;
    use postberg_engine::admission::SpoolQuota;
    use postberg_pg::Column;
    use postberg_pg::Relation;

    // 1. Oversized text PK (> MAX_PK_LEN) must be rejected BEFORE staging or catalog commit.
    let dir1 = tempfile::tempdir()?;
    let cat1 = Arc::new(LocalFsCatalog::new(dir1.path().join("t1"))?);
    let idx1 = Arc::new(LsmPkIndex::open(dir1.path().join("i1"))?);
    let text_rel = Relation {
        id: 101,
        name: "wide_pk".into(),
        namespace: "public".into(),
        identity: b'd',
        columns: vec![
            Column {
                id: 1,
                name: "k".into(),
                oid: 25,
                typmod: -1,
                key: true,
                attnum: 0,
                initial_default: None,
            },
            Column {
                id: 2,
                name: "v".into(),
                oid: 25,
                typmod: -1,
                key: false,
                attnum: 0,
                initial_default: None,
            },
        ],
        attnum_field_ids: Default::default(),
        relfilenode: None,
        pk_attnums: Vec::new(),
    };
    let mut c1 = Coordinator::open(cat1.clone(), idx1, Some(text_rel.clone()), "slot", 3)?;
    {
        let mut w = c1.begin_bootstrap(10)?;
        let err = w
            .push_row(vec![V::Text("x".repeat(80_000)), V::Text("val".into())])
            .unwrap_err();
        assert!(
            err.to_string().contains("key exceeds index limit"),
            "expected oversized PK error, got {err}"
        );
    }
    assert!(
        cat1.load()?.is_none(),
        "catalog must remain empty after oversized PK rejection"
    );

    // 2. Cross-chunk duplicate PK must be rejected BEFORE catalog snapshot commit.
    let dir2 = tempfile::tempdir()?;
    let cat2 = Arc::new(LocalFsCatalog::new(dir2.path().join("t2"))?);
    let idx2 = Arc::new(LsmPkIndex::open(dir2.path().join("i2"))?);
    let mut c2 = Coordinator::open(cat2.clone(), idx2, Some(text_rel), "slot", 3)?;
    {
        let mut w = c2.begin_bootstrap(20)?.with_chunk_limits(1 << 20, 1);
        w.push_row(vec![V::Text("dup-key".into()), V::Text("v1".into())])?;
        w.push_row(vec![V::Text("dup-key".into()), V::Text("v2".into())])?;
        let err = w.finish(Crash::None).unwrap_err();
        assert!(
            err.to_string().contains("duplicate primary key"),
            "expected duplicate PK error, got {err}"
        );
    }
    assert!(
        cat2.load()?.is_none(),
        "cross-chunk duplicate PK must not leave a committed snapshot in Iceberg"
    );

    // 3. Configured spool_max_bytes must be enforced on bootstrap sorted PK runs.
    let dir3 = tempfile::tempdir()?;
    let spool3 = dir3.path().join("spool");
    std::fs::create_dir_all(&spool3)?;
    let cat3 = Arc::new(LocalFsCatalog::new(dir3.path().join("t3"))?);
    let idx3 = Arc::new(LsmPkIndex::open(dir3.path().join("i3"))?);
    let int_rel = Relation {
        id: 103,
        name: "quota_tbl".into(),
        namespace: "public".into(),
        identity: b'd',
        columns: vec![
            Column {
                id: 1,
                name: "id".into(),
                oid: 23,
                typmod: -1,
                key: true,
                attnum: 0,
                initial_default: None,
            },
            Column {
                id: 2,
                name: "v".into(),
                oid: 25,
                typmod: -1,
                key: false,
                attnum: 0,
                initial_default: None,
            },
        ],
        attnum_field_ids: Default::default(),
        relfilenode: None,
        pk_attnums: Vec::new(),
    };
    let mut c3 = Coordinator::open(cat3.clone(), idx3, Some(int_rel), "slot", 3)?;
    c3.configure_spill(&spool3, 4 << 20)?;
    let tight_quota = SpoolQuota::new(
        &spool3,
        SpoolLimits {
            max_bytes: 1,
            max_xids: 4,
            max_fds: 16,
            reserve_bytes: 0,
            reserve_inodes: 0,
        },
        true,
    )?;
    let res: postberg_engine::Result<u64> = (|| {
        let mut w = c3
            .begin_bootstrap(30)?
            .with_chunk_limits(4 << 20, 50_000)
            .with_spool_quota(tight_quota);
        for id in 0..150_000i32 {
            w.push_row(vec![V::I32(id), V::Text("v".into())])?;
        }
        w.finish(Crash::None)
    })();
    let err = res.unwrap_err();
    assert!(
        format!("{err:?}").contains("spool byte limit"),
        "expected spool byte limit enforcement, got {err:?}"
    );
    assert!(
        cat3.load()?.is_none(),
        "quota-rejected bootstrap must not commit a snapshot"
    );
    Ok(())
}

#[test]
fn single_transaction_exceeding_256_mib_index_limit_streams_with_lsm_and_spill() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let idx_dir = dir.path().join("index");
    let spill_dir = dir.path().join("spill");
    let cat = Arc::new(LocalFsCatalog::new(dir.path().join("table"))?);
    let cp_store = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(cp_store.clone(), &slot(), 1)?;
    let idx = Arc::new(LsmPkIndex::open(&idx_dir)?);
    let mut c = managed(cat.clone(), cp.clone(), idx)?;
    c.configure_spill(&spill_dir, 1 << 20)?;

    // Exact same single-transaction shape that exceeds `INDEX_LIMIT = 256 MiB`
    // (`550 * (62004 * 8 + 768) = 273 MiB > 256 MiB`) and fails on `InMemoryPkIndex`.
    let pad = "x".repeat(62_000);
    for i in 0..550 {
        c.insert(row(&format!("{i:04}{pad}")))?;
    }
    let upload = c.freeze(10)?;
    let uploaded = upload.execute(Crash::None)?;
    c.publish_uploaded(uploaded, Crash::None)?;

    // Follow-up oversized transaction deleting the first 275 keys and updating the rest.
    for i in 0..275 {
        c.delete(&row(&format!("{i:04}{pad}")))?;
    }
    for i in 275..550 {
        c.update(row(&format!("{i:04}{pad}")), None, false)?;
    }
    c.flush(20, Crash::None)?;

    let live = c.live()?;
    assert_eq!(live.len(), 275);
    assert!(live.contains_key(&EncodedPk::default().utf8(&format!("{:04}{pad}", 275))));
    assert!(!live.contains_key(&EncodedPk::default().utf8(&format!("{:04}{pad}", 0))));

    // Cold reopen must recover all 275 surviving rows identically.
    cp.checkpoint_only(20, [(c.binding_id(), c.published_batch_id())].into())?;
    drop(c);
    let reopened = Coordinator::open_managed(
        cat,
        Arc::new(LsmPkIndex::open(dir.path().join("reopened_index"))?),
        None,
        "slot",
        3,
        Checkpoint::acquire_after_drain(cp_store, &slot(), 2)?,
        binding(),
    )?;
    assert_eq!(reopened.live()?.len(), 275);
    Ok(())
}
