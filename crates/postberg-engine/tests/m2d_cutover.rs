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

type Result<T = ()> = std::result::Result<T, exn::Exn>;
use postberg_engine::Coordinator;
use postberg_engine::Crash;
use postberg_engine::checkpoint::*;
use postberg_engine::cutover::*;
use postberg_iceberg::LocalFsCatalog;
use postberg_iceberg::MemoryStore;
use postberg_index::InMemoryPkIndex;
#[expect(
    dead_code,
    reason = "shared integration test helper module exports helpers used across multiple test binaries"
)]
mod common;
use common::*;

struct Target(Activation, Promotion);
impl ActivationTarget for Target {
    fn activate(&self, p: &Promotion) -> postberg_engine::Result<Activation> {
        assert_eq!(p, &self.1);
        Ok(self.0)
    }
}
fn complete(t: &TableCheckpoint) -> PartialCoverage {
    PartialCoverage {
        committed_pk: None,
        committed_cut_lsn: 20,
        mandatory_future_scan_obligation: false,
        reset_generation: t.reset_generation,
        membership_epoch: t.binding.membership_epoch,
        complete: true,
    }
}

#[test]
fn same_uuid_shadow_survives_loss_and_pins_feedback() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
    let mut primary = managed(
        Arc::new(LocalFsCatalog::new(dir.path())?),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    primary.insert(row("a"))?;
    primary.flush(10, Crash::None)?;
    let a = cp.table("7:1").unwrap();
    let legacy = serde_json::to_value(&a)?;
    assert!(legacy.get("partial_coverage").is_none() && legacy.get("generation").is_none());
    let mut b = a.binding.clone();
    b.destination_generation = 2;
    b.activation_id = "new".into();
    cp.begin_resync(a.binding.key(), b.clone(), 10)?;
    drop(primary);
    drop(cp);
    let cp = Checkpoint::acquire_after_drain(store, &slot(), 2)?;
    let g1 = cp.table("7:1").unwrap();
    let g2 = cp.table("7:2").unwrap();
    assert_eq!(g1.binding.table_uuid, g2.binding.table_uuid);
    assert_eq!(g2.last_snapshot_id, 0);
    assert!(g2.dictionary.is_none());
    assert_eq!(g1.required_lsn().min(g2.required_lsn()), 10);
    assert!(
        cp.checkpoint_only(
            11,
            [
                ("7:1".into(), g1.last_published_batch_id),
                ("7:2".into(), 0)
            ]
            .into()
        )
        .is_err()
    );
    assert!(
        cp.fence_cutover("7:1".into(), "7:2".into(), 20, &[19], &[])
            .is_err()
    );
    for batch in [
        BatchRange {
            first: 15,
            last: 22,
        },
        BatchRange {
            first: 21,
            last: 22,
        },
    ] {
        assert!(
            cp.fence_cutover("7:1".into(), "7:2".into(), 20, &[20], &[batch])
                .is_err()
        );
    }
    cp.fence_cutover(
        "7:1".into(),
        "7:2".into(),
        20,
        &[20],
        &[BatchRange {
            first: 15,
            last: 20,
        }],
    )?;
    assert!(cp.prepare_promotion("7:1", "7:2", vec![1]).is_err());
    Ok(())
}

#[test]
fn delayed_activation_is_replayed_after_crash_and_old_reader_pins_gc() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
    let old = Arc::new(LocalFsCatalog::new(dir.path().join("a"))?);
    let mut primary = managed(
        old.clone(),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    primary.insert(row("a"))?;
    primary.flush(10, Crash::None)?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path().join("b"))?);
    drop(Coordinator::open(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        3,
    )?);
    // Model isolated catalog refs for the same physical table UUID. Only the
    // empty catalog metadata is seeded, both snapshot chains are real commits.
    let metadata = dir.path().join("b/metadata");
    let version = std::fs::read_to_string(metadata.join("version-hint.text"))?;
    let mut meta = cat.metadata()?;
    meta["table-uuid"] = old.metadata()?["table-uuid"].clone();
    std::fs::write(
        metadata.join(format!("v{}.metadata.json", version.trim())),
        serde_json::to_vec(&meta)?,
    )?;
    let mut b = binding();
    b.table_uuid = cat.metadata()?["table-uuid"].as_str().unwrap().into();
    b.destination_generation = 2;
    b.activation_id = "next".into();
    cp.begin_resync("7:1".into(), b.clone(), 10)?;
    cp.fence_cutover("7:1".into(), "7:2".into(), 20, &[10, 20], &[])?;
    drop(primary);
    drop(cp);
    let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 2)?;
    let mut shadow = Coordinator::open_managed(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        3,
        cp.clone(),
        b.clone(),
    )?;
    shadow.insert(row("a"))?;
    shadow.flush(20, Crash::None)?;
    drop(shadow);
    let a = cp.table("7:1").unwrap();
    assert_ne!(a.dictionary, cp.table("7:2").unwrap().dictionary);
    let reader = cp.reader(&a.binding, old.as_ref(), a.last_snapshot_id)?;
    cp.record_coverage(a.clone(), complete(&a))?;
    let t = cp.table("7:2").unwrap();
    let mut p = complete(&t);
    p.complete = false;
    p.committed_pk = Some(vec![5]);
    p.mandatory_future_scan_obligation = true;
    cp.record_coverage(t.clone(), p)?;
    assert!(cp.prepare_promotion("7:1", "7:2", vec![1]).is_err());
    cp.record_coverage(cp.table("7:2").unwrap(), complete(&t))?;
    let id = cp.prepare_promotion("7:1", "7:2", vec![8; 8192])?;
    assert!(serde_json::to_vec(&cp.root())?.len() < 4096);
    let (intent, _) = cp.load_promotion(&id)?;
    assert_eq!(intent.successor.snapshot, t.last_snapshot_id);
    assert_eq!(
        intent.previous.binding.table_uuid,
        intent.successor.binding.table_uuid
    );
    assert_ne!(
        intent.previous.binding.key(),
        intent.successor.binding.key()
    );
    assert_eq!(intent.activation_request, vec![8; 8192]);
    assert_eq!(
        cp.resolve_promotion(&id, &Target(Activation::Unknown, intent.clone()))?,
        Activation::Unknown
    );
    drop(cp);
    let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 3)?;
    assert!(cp.register(a.binding.clone()).is_err());
    assert!(cp.register(b.clone()).is_err());
    assert!(
        cp.checkpoint_only(
            21,
            [
                ("7:1".into(), a.last_published_batch_id),
                ("7:2".into(), t.last_published_batch_id)
            ]
            .into()
        )
        .is_err()
    );
    assert_eq!(
        cp.resolve_promotion(&id, &Target(Activation::Activated, intent))?,
        Activation::Activated
    );
    drop(cp);
    let cp = Checkpoint::acquire_after_drain(store, &slot(), 4)?;
    assert!(cp.load_promotion(&id).is_err());
    assert!(cp.register(a.binding).is_err());
    assert_eq!(
        cp.table("7:2").unwrap().generation,
        Some(Generation::Active {
            resume_after: 20,
            index_generation: t.dict_generation
        })
    );
    assert!(cp.retire_generation("7:1".into(), true).is_err());
    cp.release_reader(reader)?;
    assert!(cp.retire_generation("7:1".into(), false).is_err());
    cp.retire_generation("7:1".into(), true)?;
    assert!(cp.table("7:1").is_none());
    let mut live = Coordinator::open_managed(
        cat,
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "slot",
        3,
        cp.clone(),
        b,
    )?;
    live.insert(row("b"))?;
    live.flush(21, Crash::None)?;
    assert_eq!(cp.table("7:2").unwrap().last_data_lsn, 21);
    Ok(())
}
