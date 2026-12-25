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

//! End-to-end cross-track M2-D integration: `postberg-pg` codec/markers + `backfill` state
//! machine + `checkpoint` durable partial coverage + `cutover` dual-generation promotion.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;

type Result<T = ()> = std::result::Result<T, exn::Exn>;
use postberg_engine::Coordinator;
use postberg_engine::Crash;
use postberg_engine::backfill::Attempt;
use postberg_engine::backfill::Backfill;
use postberg_engine::backfill::Change;
use postberg_engine::backfill::DurableCursor;
use postberg_engine::backfill::EncodedPkKey;
use postberg_engine::backfill::Lsn;
use postberg_engine::backfill::PartialCoverageDescriptor;
use postberg_engine::backfill::Signal;
use postberg_engine::backfill::Transaction;
use postberg_engine::checkpoint::Checkpoint;
use postberg_engine::cutover::Activation;
use postberg_engine::cutover::ActivationTarget;
use postberg_engine::cutover::BatchRange;
use postberg_engine::cutover::PartialCoverage;
use postberg_engine::cutover::Promotion;
use postberg_iceberg::LocalFsCatalog;
use postberg_iceberg::MemoryStore;
use postberg_index::InMemoryPkIndex;
use postberg_pg::Event;
use postberg_pg::PgValue as V;
use postberg_pg::PkColumnSpec;
use postberg_pg::PkColumnType;
use postberg_pg::WATERMARK_PREFIX;
use postberg_pg::WatermarkKind;
use postberg_pg::WatermarkMarker;
use postberg_pg::encode_pk_v1;
use postberg_pg::extract_watermark_marker;

#[expect(
    dead_code,
    reason = "shared integration test helper module exports helpers used across multiple test binaries"
)]
mod common;
use common::*;

struct RecordingTarget(Mutex<Option<Promotion>>);

impl ActivationTarget for RecordingTarget {
    fn activate(&self, intent: &Promotion) -> postberg_engine::Result<Activation> {
        *self.0.lock().unwrap() = Some(intent.clone());
        Ok(Activation::Activated)
    }
}

#[test]
fn end_to_end_pg_markers_backfill_partial_coverage_and_dual_generation_cutover() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;

    // Serving primary generation G1 on table OID 7.
    let g1_cat = Arc::new(LocalFsCatalog::new(dir.path().join("g1"))?);
    let mut g1 = managed(g1_cat, cp.clone(), Arc::new(InMemoryPkIndex::default()))?;
    g1.insert(row("a"))?;
    g1.flush(100, Crash::None)?;

    let g1_rec = cp.table("7:1").unwrap();
    let mut g2_binding = g1_rec.binding.clone();
    g2_binding.destination_generation = 2;
    g2_binding.activation_id = "act-g2".into();
    cp.begin_resync(g1_rec.binding.key(), g2_binding.clone(), 100)?;

    // Track 1: pk_codec_v1 composite key + non-transactional `postberg.wm` LOW/HIGH markers.
    let pk_specs = vec![PkColumnSpec {
        name: "k".into(),
        ty: PkColumnType::Text,
    }];
    let encode = |r: &[V]| -> postberg_engine::Result<EncodedPkKey> {
        Ok(EncodedPkKey(encode_pk_v1(&pk_specs, &r[..1]).map_err(
            |e| postberg_engine::EngineError::new(e.to_string()),
        )?))
    };

    // Track 2: Backfill staged prefix + concurrent update in [LOW, HIGH].
    let mut bf = Backfill::recover(
        DurableCursor(PartialCoverageDescriptor {
            committed_pk: None,
            committed_cut_lsn: Lsn(100),
            mandatory_future_scan_obligation: true,
            reset_generation: 0,
            membership_epoch: g2_binding.membership_epoch,
            complete: false,
        }),
        BTreeMap::new(),
    )?;

    let mut attempt = Attempt::register(
        g2_binding.key(),
        2,
        0,
        bf.working.clone(),
        dir.path(),
        64 << 10,
    )?;
    let aid = attempt.id.clone();

    let low_wm = WatermarkMarker {
        kind: WatermarkKind::Low,
        attempt_token: aid.token,
        table_binding_id: g2_binding.key(),
        backfill_gen: 2,
        chunk_index: 0,
    };
    let low_event = Event::Message {
        transactional: false,
        lsn: 110,
        prefix: WATERMARK_PREFIX.into(),
        data: low_wm.encode()?,
    };
    let (low_lsn, decoded_low) = extract_watermark_marker(&low_event)?.unwrap();
    assert_eq!(decoded_low.attempt_token, aid.token);
    assert!(attempt.signal(&aid, Signal::Low(Lsn(low_lsn))));

    let key_b = encode(&[V::Text("b".into()), V::Text("old".into())])?;
    attempt.hold(&Transaction {
        end_lsn: Lsn(115),
        changes: vec![Change::Update {
            old_pk: key_b.clone(),
            before: Some(vec![V::Text("b".into()), V::Text("old".into())]),
            after: vec![V::Text("b".into()), V::Text("updated".into())],
        }],
    })?;

    assert!(attempt.signal(
        &aid,
        Signal::Page {
            rows: vec![
                vec![V::Text("a".into()), V::Text("1".into())],
                vec![V::Text("b".into()), V::Text("old".into())],
            ],
            eof: true,
        },
    ));

    let high_wm = WatermarkMarker {
        kind: WatermarkKind::High,
        attempt_token: aid.token,
        table_binding_id: g2_binding.key(),
        backfill_gen: 2,
        chunk_index: 0,
    };
    let high_event = Event::Message {
        transactional: false,
        lsn: 120,
        prefix: WATERMARK_PREFIX.into(),
        data: high_wm.encode()?,
    };
    let (high_lsn, _) = extract_watermark_marker(&high_event)?.unwrap();
    assert!(attempt.signal(&aid, Signal::High(Lsn(high_lsn))));

    bf.install(attempt, &encode)?;

    // Track 3: Persist G2 rows + durable PartialCoverage into Checkpoint (same table_uuid
    // isolated ref), fence at K=120, prepare & resolve promotion, and retire G1.
    let g2_cat = Arc::new(LocalFsCatalog::new(dir.path().join("g2"))?);
    drop(Coordinator::open(
        g2_cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "s",
        3,
    )?);
    let g2_meta_dir = dir.path().join("g2/metadata");
    let ver = std::fs::read_to_string(g2_meta_dir.join("version-hint.text"))?;
    let mut g2_meta = g2_cat.metadata()?;
    g2_meta["table-uuid"] = serde_json::Value::String(g1_rec.binding.table_uuid.clone());
    std::fs::write(
        g2_meta_dir.join(format!("v{}.metadata.json", ver.trim())),
        serde_json::to_vec(&g2_meta)?,
    )?;
    let mut g2 = Coordinator::open_managed(
        g2_cat,
        Arc::new(InMemoryPkIndex::default()),
        Some(relation()),
        "s",
        3,
        cp.clone(),
        g2_binding.clone(),
    )?;

    bf.publish(|cut, rows| {
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[&key_b].values[1], V::Text("updated".into()));
        for full in rows.values() {
            g2.insert(full.values.clone())?;
        }
        g2.flush(cut.0.committed_cut_lsn.0, Crash::None)?;
        let prior = cp.table(&g2_binding.key()).unwrap();
        let cov = PartialCoverage::from(cut.0.clone());
        cp.record_coverage(prior, cov)
    })?;

    // Advance G1 through K=120 before fencing and promoting G2.
    g1.insert(row("b"))?;
    g1.flush(120, Crash::None)?;
    cp.fence_cutover(
        g1_rec.binding.key(),
        g2_binding.key(),
        120,
        &[100, 120],
        &[BatchRange {
            first: 101,
            last: 120,
        }],
    )?;
    let intent_id = cp.prepare_promotion(
        &g1_rec.binding.key(),
        &g2_binding.key(),
        b"swap-g1-to-g2".to_vec(),
    )?;
    let target = RecordingTarget(Mutex::new(None));
    assert_eq!(
        cp.resolve_promotion(&intent_id, &target)?,
        Activation::Activated
    );
    let applied = target.0.lock().unwrap().clone().unwrap();
    assert_eq!(applied.k, 120);
    assert_eq!(applied.successor.binding.destination_generation, 2);
    cp.retire_generation(g1_rec.binding.key(), true)?;

    // Roundtrip PartialCoverage <-> PartialCoverageDescriptor cleanly.
    let roundtrip: PartialCoverageDescriptor = PartialCoverage {
        committed_pk: None,
        committed_cut_lsn: 120,
        mandatory_future_scan_obligation: false,
        reset_generation: 0,
        membership_epoch: g2_binding.membership_epoch,
        complete: true,
    }
    .into();
    roundtrip.validate()?;
    Ok(())
}
