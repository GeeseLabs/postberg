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
use std::path::Path;
use std::time::Duration;

use postberg_engine::EngineError;
use postberg_engine::backfill::*;
use postberg_pg::PgValue as V;
use tempfile::tempdir;

type Result<T = ()> = std::result::Result<T, exn::Exn>;

fn key(n: i32) -> EncodedPkKey {
    EncodedPkKey(n.to_be_bytes().to_vec())
}
fn encode(row: &[V]) -> postberg_engine::Result<EncodedPkKey> {
    match row.first() {
        Some(V::I32(n)) => Ok(key(*n)),
        _ => exn::bail!(EngineError::new("invalid PK")),
    }
}
fn row(n: i32, v: i32) -> Vec<V> {
    vec![V::I32(n), V::I32(v)]
}
fn tx(end: u64, changes: Vec<Change>) -> Transaction {
    Transaction {
        end_lsn: Lsn(end),
        changes,
    }
}
fn update(from: i32, to: i32) -> Change {
    Change::Update {
        old_pk: key(from),
        before: None,
        after: vec![V::I32(to), V::Unchanged],
    }
}
fn start() -> postberg_engine::Result<Backfill> {
    Backfill::recover(
        DurableCursor(PartialCoverageDescriptor {
            committed_pk: None,
            committed_cut_lsn: Lsn(0),
            complete: false,
            mandatory_future_scan_obligation: true,
            reset_generation: 1,
            membership_epoch: 2,
        }),
        Rows::new(),
    )
}
fn window(
    state: &Backfill,
    dir: &Path,
    high: u64,
    rows: Vec<Vec<V>>,
    eof: bool,
) -> Result<Attempt> {
    let mut a = Attempt::register("C".into(), 1, high, state.working.clone(), dir, 1)?;
    let id = a.id.clone();
    let mut stale = id.clone();
    stale.token = uuid::Uuid::new_v4();
    assert!(!a.signal(&stale, Signal::Low(Lsn(0))));
    assert!(a.signal(&id, Signal::High(Lsn(high))));
    assert!(!a.signal(&id, Signal::High(Lsn(high + 1))));
    assert!(a.signal(&id, Signal::Page { rows, eof }));
    assert!(!a.ready());
    assert!(a.signal(&id, Signal::Low(Lsn(high - 10))));
    assert!(a.ready());
    Ok(a)
}

// The oracle has no cursor, TOAST, tombstone or range logic.
fn parity(rows: &Rows, expected: &BTreeMap<i32, i32>) {
    assert_eq!(rows.len(), expected.len());
    for (&n, &v) in expected {
        assert_eq!(rows[&key(n)].values, row(n, v));
    }
}
#[test]
fn staged_prefix_rekey_crash_and_eof() -> Result<()> {
    let dir = tempdir()?;
    let mut s = start()?;
    let mut oracle = BTreeMap::from([(50, 7), (60, 8)]);
    s.install(
        window(&s, dir.path(), 80, vec![row(50, 7)], false)?,
        &encode,
    )?;
    s.install(
        window(&s, dir.path(), 95, vec![row(60, 8)], false)?,
        &encode,
    )?;
    assert_eq!(s.durable.0.committed_cut_lsn, Lsn(0));
    parity(&s.rows, &oracle);
    let rekey = tx(100, vec![update(50, 500)]);
    let delete = tx(110, vec![Change::Delete(key(50))]);
    s.commit(rekey.clone(), &encode)?;
    s.commit(delete.clone(), &encode)?;
    oracle.remove(&50);
    s.commit(
        tx(
            120,
            vec![Change::Update {
                old_pk: key(60),
                before: None,
                after: vec![V::Unchanged, V::I32(9)],
            }],
        ),
        &encode,
    )?;
    oracle.insert(60, 9);
    parity(&s.rows, &oracle);
    assert!(
        s.publish(|_, _| exn::bail!(EngineError::new("CAS failed")))
            .is_err()
    );
    assert_eq!(s.durable.0.committed_cut_lsn, Lsn(0));
    let mut disk = vec![];
    s.publish(|cut, rows| {
        disk = serde_json::to_vec(&(&cut.0, rows.iter().collect::<Vec<_>>()))
            .map_err(|e| exn::Exn::new(e).raise(EngineError::new("serialize")))?;
        Ok(())
    })?;
    assert!(s.durable.0.should_suppress_on_replay(&key(50), Lsn(100)));
    assert!(!s.durable.0.should_suppress_on_replay(&key(500), Lsn(100)));
    s.install(
        window(&s, dir.path(), 140, vec![row(500, 7)], true)?,
        &encode,
    )?;
    drop(s);
    let (durable, rows): (PartialCoverageDescriptor, Vec<(EncodedPkKey, FullRow)>) =
        serde_json::from_slice(&disk)?;
    let mut s = Backfill::recover(DurableCursor(durable), rows.into_iter().collect())?;
    s.commit(rekey, &encode)?;
    s.commit(delete, &encode)?;
    assert!(s.working.0.mandatory_future_scan_obligation);
    parity(&s.rows, &oracle);
    oracle.insert(500, 7);
    let mut a = window(&s, dir.path(), 140, vec![row(500, 7)], true)?;
    a.hold(&tx(139, vec![Change::Insert(row(800, 10))]))?;
    oracle.insert(800, 10);
    s.install(a, &encode)?;
    assert!(s.working.0.complete);
    parity(&s.rows, &oracle);
    s.commit(tx(141, vec![update(800, 900)]), &encode)?;
    oracle.remove(&800);
    oracle.insert(900, 10);
    parity(&s.rows, &oracle);
    Ok(())
}

#[test]
fn spill_tombstones_truncate_and_attempt_failure() -> Result<()> {
    let dir = tempdir()?;
    let mut s = start()?;
    let mut a = window(&s, dir.path(), 20, vec![row(1, 2), row(2, 3)], false)?;
    a.hold(&tx(10, vec![Change::Delete(key(1))]))?;
    a.hold(&tx(
        11,
        vec![Change::Insert(row(2, 3)), Change::Delete(key(2))],
    ))?;
    for n in 12..20 {
        a.hold(&tx(
            n,
            vec![Change::Insert(row(1, n as i32)), Change::Delete(key(1))],
        ))?;
    }
    a.hold(&tx(20, vec![Change::Insert(row(1, 99))]))?;
    s.install(a, &encode)?;
    parity(&s.rows, &BTreeMap::from([(1, 99)]));
    assert_eq!(s.rows[&key(1)].origins, vec![Lsn(20); 2]);
    for bad in [update(500, 1), Change::SchemaBarrier { compatible: false }] {
        let mut a = window(&s, dir.path(), 40, vec![], true)?;
        a.hold(&tx(32, vec![Change::Delete(key(1)), bad]))?;
        assert!(s.install(a, &encode).is_err());
        assert_eq!(s.working.0.committed_cut_lsn, Lsn(20));
        parity(&s.rows, &BTreeMap::from([(1, 99)]));
    }
    assert!(
        s.install(
            window(&s, dir.path(), 40, vec![row(5, 1), row(5, 2)], true)?,
            &encode
        )
        .is_err()
    );
    let mut a = window(&s, dir.path(), 40, vec![row(3, 4)], true)?;
    a.hold(&tx(
        31,
        vec![
            Change::Insert(row(6, 1)),
            Change::Truncate,
            Change::Insert(row(7, 2)),
            update(7, 8),
        ],
    ))?;
    s.install(a, &encode)?;
    parity(&s.rows, &BTreeMap::from([(8, 2)]));
    assert_eq!(dir.path().read_dir()?.count(), 0);
    Ok(())
}

#[test]
fn reverse_rekey_full_and_empty_final_page() -> Result<()> {
    let dir = tempdir()?;
    let mut s = start()?;
    s.install(
        window(&s, dir.path(), 20, vec![row(10, 1)], false)?,
        &encode,
    )?;
    let mut a = window(&s, dir.path(), 40, vec![row(20, 3)], false)?;
    a.hold(&tx(
        31,
        vec![
            Change::Update {
                old_pk: key(500),
                before: Some(row(500, 42)),
                after: vec![V::I32(1), V::Unchanged],
            },
            update(10, 15),
        ],
    ))?;
    s.install(a, &encode)?;
    let mut a = window(&s, dir.path(), 60, vec![], true)?;
    a.hold(&tx(59, vec![Change::Insert(row(999, 4))]))?;
    s.install(a, &encode)?;
    parity(
        &s.rows,
        &BTreeMap::from([(1, 42), (15, 1), (20, 3), (999, 4)]),
    );
    Ok(())
}

#[test]
fn handoff_single_owner_and_recovery_at_four_cuts() -> Result<()> {
    use Stream::Boot;
    use Stream::Main;
    let history = [
        (Boot, tx(11, vec![Change::Insert(row(2, 4))])),
        (Main, tx(12, vec![update(1, 3)])),
        (Boot, tx(13, vec![Change::Delete(key(2))])),
        (
            Boot,
            tx(14, vec![Change::SchemaBarrier { compatible: true }]),
        ),
        (Main, tx(15, vec![Change::Truncate])),
        (Boot, tx(16, vec![Change::Insert(row(4, 8))])),
        (Main, tx(17, vec![update(4, 5)])),
    ];
    let copy = || {
        BootstrapHandoffCoordinator::copied(
            Rows::from([(key(1), FullRow::new(row(1, 9), Lsn(10))?)]),
            Lsn(10),
            Lsn(18),
            history
                .iter()
                .map(|(owner, t)| (t.end_lsn, *owner))
                .collect(),
        )
    };
    assert!(
        BootstrapHandoffCoordinator::copied(
            Rows::new(),
            Lsn(10),
            Lsn(18),
            vec![(Lsn(12), Boot), (Lsn(12), Main)]
        )
        .is_err()
    );
    for crash in 0..4 {
        let mut root = None;
        let mut c = copy()?;
        assert!(c.apply(Main, history[0].1.clone(), &encode).is_err());
        assert!(c.apply(Main, history[1].1.clone(), &encode).is_err());
        assert!(c.handoff(|_, _| Ok(())).is_err());
        let catch_up = |c: &mut BootstrapHandoffCoordinator| -> Result<()> {
            for (owner, t) in &history {
                c.apply(*owner, t.clone(), &encode)?;
                assert!(c.apply(*owner, t.clone(), &encode).is_err());
            }
            Ok(())
        };
        if crash >= 1 {
            catch_up(&mut c)?;
        }
        if crash == 2 {
            assert!(
                c.handoff(|_, _| exn::bail!(EngineError::new("CAS unavailable")))
                    .is_err()
            );
        }
        assert!(c.drop_boot(|| Ok(())).is_err());
        if crash == 3 {
            c.handoff(|cut, rows| {
                root = Some((cut, rows.clone()));
                Ok(())
            })?;
        }
        drop(c);
        let recovered = BootstrapHandoffCoordinator::recover_installed(Lsn(18), || Ok(root));
        let c = if crash == 3 {
            recovered?
        } else {
            assert!(recovered.is_err());
            let mut retry = copy()?;
            catch_up(&mut retry)?;
            retry.handoff(|cut, rows| {
                assert_eq!(cut, Lsn(18));
                parity(rows, &BTreeMap::from([(5, 8)]));
                Ok(())
            })?;
            retry
        };
        c.drop_boot(|| Ok(()))?;
        let mut live = c.main_after_handoff()?;
        parity(&live.rows, &BTreeMap::from([(5, 8)]));
        live.commit(tx(19, vec![update(5, 6)]), &encode)?;
        parity(&live.rows, &BTreeMap::from([(6, 8)]));
    }
    Ok(())
}

#[test]
fn retry_stall_and_window_deadlines() -> Result<()> {
    for fallback in [
        BackfillEscalation::BootstrapSlotHandoff,
        BackfillEscalation::FullRebootstrap,
        BackfillEscalation::DiagnosedStop,
    ] {
        let bounds = BackfillBounds {
            window_timeout: Duration::from_secs(5),
            max_stall: Duration::from_secs(60),
            max_retries: 2,
            fallback,
        };
        assert_eq!(bounds.check(Duration::ZERO, Duration::ZERO, 2)?, None);
        assert!(
            bounds
                .check(bounds.window_timeout, Duration::ZERO, 0)
                .is_err()
        );
        assert_eq!(
            bounds.check(Duration::ZERO, bounds.max_stall, 0)?,
            Some(fallback)
        );
        assert_eq!(
            bounds.check(Duration::ZERO, Duration::ZERO, 3)?,
            Some(fallback)
        );
    }
    Ok(())
}

#[test]
fn pre_low_replay_and_cancel_do_not_publish_mixed_state() -> Result<()> {
    let dir = tempdir()?;
    let mut s = start()?;
    s.install(
        window(&s, dir.path(), 20, vec![row(10, 7)], false)?,
        &encode,
    )?;
    let mut a = window(&s, dir.path(), 40, vec![row(15, 6)], false)?;
    // A pre-LOW truncate must reset the old prefix but leave the fenced SQL page intact.
    a.hold(&tx(29, vec![Change::Truncate, Change::Insert(row(1, 2))]))?;
    a.hold(&tx(30, vec![Change::Insert(row(15, 6))]))?;
    a.hold(&tx(31, vec![update(1, 12)]))?;
    s.install(a, &encode)?;
    parity(&s.rows, &BTreeMap::from([(12, 2), (15, 6)]));
    let mut a = window(&s, dir.path(), 60, vec![], true)?;
    a.hold(&tx(61, vec![Change::Delete(key(12))]))?;
    assert!(s.install(a, &encode).is_err());
    parity(&s.rows, &BTreeMap::from([(12, 2), (15, 6)]));
    assert_eq!(s.working.0.committed_cut_lsn, Lsn(40));
    Ok(())
}

#[test]
fn spilled_tombstone_does_not_kill_subsequent_insert_and_matches_in_memory() -> Result<()> {
    let run_with_budget = |budget: usize| -> Result<(Rows, InstalledDelta)> {
        let dir = tempdir()?;
        let mut s = start()?;
        s.install(
            window(&s, dir.path(), 20, vec![row(1, 10), row(5, 50)], false)?,
            &encode,
        )?;
        let mut a = Attempt::register("b".into(), 1, 2, s.working.clone(), dir.path(), budget)?;
        let id = a.id.clone();
        assert!(a.signal(&id, Signal::Low(Lsn(30))));
        assert!(a.signal(
            &id,
            Signal::Page {
                rows: vec![row(10, 100)],
                eof: false,
            }
        ));
        assert!(a.signal(&id, Signal::High(Lsn(50))));
        // DELETE 1 (in prefix), then INSERT 9 (triggers spill under tiny budget), then INSERT 1
        // again (stays in pending). Spilled tombstone for key=1 must NOT clobber the newer INSERT
        // 1.
        a.hold(&tx(31, vec![Change::Delete(key(1))]))?;
        a.hold(&tx(
            32,
            vec![
                Change::Insert(row(6, 60)),
                Change::Insert(row(7, 70)),
                Change::Insert(row(8, 80)),
                Change::Insert(row(9, 90)),
            ],
        ))?;
        a.hold(&tx(33, vec![Change::Insert(row(1, 999))]))?;
        let delta = s.install_delta(a, &encode)?;
        Ok((s.rows, delta))
    };

    let (in_mem_rows, in_mem_delta) = run_with_budget(1 << 20)?;
    let (spilled_rows, spilled_delta) = run_with_budget(64)?;
    assert_eq!(spilled_rows, in_mem_rows);
    assert_eq!(spilled_delta, in_mem_delta);
    assert!(spilled_delta.deletes.is_empty());
    assert_eq!(
        spilled_delta.upserts.get(&key(1)).unwrap().values,
        row(1, 999)
    );
    parity(
        &spilled_rows,
        &BTreeMap::from([
            (1, 999),
            (5, 50),
            (6, 60),
            (7, 70),
            (8, 80),
            (9, 90),
            (10, 100),
        ]),
    );

    // InstalledDelta::merge must also clear an earlier delete when a later delta re-inserts the
    // key.
    let mut merged = InstalledDelta {
        cleared: false,
        upserts: BTreeMap::new(),
        deletes: vec![key(1)],
    };
    merged.merge(InstalledDelta {
        cleared: false,
        upserts: BTreeMap::from([(key(1), FullRow::new(row(1, 777), Lsn(60))?)]),
        deletes: Vec::new(),
    });
    assert!(merged.deletes.is_empty());
    assert_eq!(merged.upserts.get(&key(1)).unwrap().values, row(1, 777));
    Ok(())
}

#[test]
fn unchanged_toast_resolves_from_sql_page_and_committed_prefix_and_skips_deferred_future_rows()
-> Result<()> {
    let dir = tempdir().unwrap();
    let mut bf = Backfill::recover(
        DurableCursor(PartialCoverageDescriptor {
            committed_pk: Some(key(2)),
            committed_cut_lsn: Lsn(10),
            mandatory_future_scan_obligation: true,
            reset_generation: 0,
            membership_epoch: 1,
            complete: false,
        }),
        BTreeMap::new(),
    )?;

    // Chunk 2 scans keys [3, 5] (not EOF).
    let mut a = Attempt::register("t:1".into(), 1, 1, bf.working.clone(), dir.path(), 1 << 20)?;
    let id = a.id.clone();
    assert!(a.signal(&id, Signal::Low(Lsn(20))));
    assert!(a.signal(
        &id,
        Signal::Page {
            rows: vec![
                vec![V::I32(3), V::Text("sql-toast-3".into())],
                vec![V::I32(5), V::Text("sql-toast-5".into())],
            ],
            eof: false,
        }
    ));
    assert!(a.signal(&id, Signal::High(Lsn(60))));

    // 1. Update on unscanned future row key=99 with unchanged TOAST & before=None MUST skip
    //    cleanly.
    // 2. Update moving covered prefix key=1 (already evicted from `bf.rows`) -> key=4 resolves via
    //    `resolve_committed`.
    // 3. Update on current SQL-page row key=3 -> key=3 with unchanged TOAST resolves from `sql`.
    // 4. Update moving covered key=5 -> unscanned future key=99 emits only delete(5) without TOAST
    //    error.
    a.hold(&tx(
        25,
        vec![
            Change::Update {
                old_pk: key(99),
                before: None,
                after: vec![V::I32(99), V::Unchanged],
            },
            Change::Update {
                old_pk: key(1),
                before: None,
                after: vec![V::I32(4), V::Unchanged],
            },
            Change::Update {
                old_pk: key(3),
                before: None,
                after: vec![V::I32(3), V::Unchanged],
            },
            Change::Update {
                old_pk: key(5),
                before: None,
                after: vec![V::I32(99), V::Unchanged],
            },
        ],
    ))?;

    let mut committed = |k: &EncodedPkKey| -> postberg_engine::Result<Option<Vec<V>>> {
        if *k == key(1) {
            Ok(Some(vec![V::I32(1), V::Text("committed-toast-1".into())]))
        } else {
            Ok(None)
        }
    };
    let delta = bf.install_delta_with_resolver(a, &encode, &mut committed)?;
    assert_eq!(delta.deletes, vec![key(1)]);
    assert_eq!(
        delta.upserts.get(&key(4)).unwrap().values,
        vec![V::I32(4), V::Text("committed-toast-1".into())]
    );
    assert_eq!(
        delta.upserts.get(&key(3)).unwrap().values,
        vec![V::I32(3), V::Text("sql-toast-3".into())]
    );
    assert!(!delta.upserts.contains_key(&key(5)));
    assert!(!delta.upserts.contains_key(&key(99)));

    // 5. Moving an unscanned future row (key=99) INTO covered prefix (key=2) with unchanged TOAST
    //    and `before: None` MUST fail closed instead of silently writing NULL.
    let mut a2 = Attempt::register("t:1".into(), 1, 2, bf.working.clone(), dir.path(), 1 << 20)?;
    let id2 = a2.id.clone();
    assert!(a2.signal(&id2, Signal::Low(Lsn(60))));
    assert!(a2.signal(
        &id2,
        Signal::Page {
            rows: vec![vec![V::I32(10), V::Text("p10".into())]],
            eof: true,
        }
    ));
    assert!(a2.signal(&id2, Signal::High(Lsn(80))));
    a2.hold(&tx(
        70,
        vec![Change::Update {
            old_pk: key(99),
            before: None,
            after: vec![V::I32(2), V::Unchanged],
        }],
    ))?;
    assert!(
        bf.install_delta_with_resolver(a2, &encode, &mut |_| Ok(None))
            .is_err()
    );
    Ok(())
}

#[test]
fn cross_time_sql_toast_isolation_and_composite_pk_unchanged_fail_closed() -> Result<()> {
    let dir = tempdir().unwrap();

    // 1. Pre-LOW (`at <= low`) PK-migrating update MUST NOT read future `sql.get(old_pk)`.
    {
        let mut bf = Backfill::recover(
            DurableCursor(PartialCoverageDescriptor {
                committed_pk: Some(key(2)),
                committed_cut_lsn: Lsn(10),
                mandatory_future_scan_obligation: true,
                reset_generation: 0,
                membership_epoch: 1,
                complete: false,
            }),
            BTreeMap::new(),
        )?;
        let mut a = Attempt::register(
            "t:prelow".into(),
            1,
            1,
            bf.working.clone(),
            dir.path(),
            1 << 20,
        )?;
        let id = a.id.clone();
        assert!(a.signal(&id, Signal::Low(Lsn(30))));
        assert!(a.signal(
            &id,
            Signal::Page {
                rows: vec![vec![V::I32(5), V::Text("future-poison-5".into())]],
                eof: false,
            }
        ));
        assert!(a.signal(&id, Signal::High(Lsn(60))));
        // At LSN 20 (<= low 30), key 5 migrates into covered prefix key 1 with Unchanged TOAST.
        // Reading `sql` (snapshot >= 30) would copy "future-poison-5" into key 1!
        a.hold(&tx(
            20,
            vec![Change::Update {
                old_pk: key(5),
                before: None,
                after: vec![V::I32(1), V::Unchanged],
            }],
        ))?;
        let err = bf
            .install_delta_with_resolver(a, &encode, &mut |_| Ok(None))
            .expect_err("pre-LOW update must never borrow TOAST from future SQL snapshot");
        assert!(err.to_string().contains("unresolved TOAST"), "{err}");
    }

    // 2. In-window (`at > low`) PK-changing update (`old_pk != new_pk`) MUST NOT borrow TOAST
    //    directly from `sql` OR transitively from a prior in-place update that borrowed `sql`.
    for two_step in [false, true] {
        let mut bf = Backfill::recover(
            DurableCursor(PartialCoverageDescriptor {
                committed_pk: None,
                committed_cut_lsn: Lsn(10),
                mandatory_future_scan_obligation: true,
                reset_generation: 0,
                membership_epoch: 1,
                complete: false,
            }),
            BTreeMap::new(),
        )?;
        let mut a = Attempt::register(
            "t:pkchg".into(),
            1,
            0,
            bf.working.clone(),
            dir.path(),
            1 << 20,
        )?;
        let id = a.id.clone();
        assert!(a.signal(&id, Signal::Low(Lsn(20))));
        assert!(a.signal(
            &id,
            Signal::Page {
                rows: vec![
                    vec![V::I32(3), V::Text("future-reused-3".into())],
                    vec![V::I32(10), V::Text("tail".into())],
                ],
                eof: true,
            }
        ));
        assert!(a.signal(&id, Signal::High(Lsn(60))));
        let mut changes = Vec::new();
        if two_step {
            changes.push(Change::Update {
                old_pk: key(3),
                before: None,
                after: vec![V::I32(3), V::Unchanged],
            });
        }
        changes.push(Change::Update {
            old_pk: key(3),
            before: None,
            after: vec![V::I32(4), V::Unchanged],
        });
        a.hold(&tx(30, changes))?;
        let err = bf
            .install_delta_with_resolver(a, &encode, &mut |_| Ok(None))
            .expect_err("PK-changing update must not copy TOAST from future SQL snapshot");
        assert!(err.to_string().contains("unresolved TOAST"), "{err}");
    }

    // 3. Composite PK `(k1, k2)` where an unscanned row `(10, 1)` mutates `k1 -> 1` while `k2` is
    //    `V::Unchanged` MUST fail closed instead of silently dropping the migrated row.
    {
        let comp_encode = |r: &[V]| -> postberg_engine::Result<EncodedPkKey> {
            match (&r[0], &r[1]) {
                (V::I32(k1), V::I32(k2)) => {
                    let mut bytes = Vec::with_capacity(8);
                    bytes.extend_from_slice(&((*k1 as u32) ^ 0x8000_0000).to_be_bytes());
                    bytes.extend_from_slice(&((*k2 as u32) ^ 0x8000_0000).to_be_bytes());
                    Ok(EncodedPkKey(bytes))
                }
                _ => exn::bail!(postberg_engine::EngineError::new(
                    "non-concrete composite pk"
                )),
            }
        };
        let cov_key = comp_encode(&[V::I32(5), V::I32(1)])?;
        let old_key = comp_encode(&[V::I32(10), V::I32(1)])?;
        let mut bf = Backfill::recover(
            DurableCursor(PartialCoverageDescriptor {
                committed_pk: Some(cov_key),
                committed_cut_lsn: Lsn(10),
                mandatory_future_scan_obligation: true,
                reset_generation: 0,
                membership_epoch: 1,
                complete: false,
            }),
            BTreeMap::new(),
        )?;
        let mut a = Attempt::register(
            "t:comp".into(),
            1,
            1,
            bf.working.clone(),
            dir.path(),
            1 << 20,
        )?;
        let id = a.id.clone();
        assert!(a.signal(&id, Signal::Low(Lsn(20))));
        assert!(a.signal(
            &id,
            Signal::Page {
                rows: vec![vec![V::I32(6), V::I32(1), V::Text("p6".into())]],
                eof: false,
            }
        ));
        assert!(a.signal(&id, Signal::High(Lsn(60))));
        a.hold(&tx(
            30,
            vec![Change::Update {
                old_pk: old_key,
                before: None,
                after: vec![V::I32(1), V::Unchanged, V::Text("migrated".into())],
            }],
        ))?;
        let err = bf
            .install_delta_with_resolver(a, &comp_encode, &mut |_| Ok(None))
            .expect_err("composite PK with Unchanged key column must fail closed");
        assert!(err.to_string().contains("unresolved TOAST"), "{err}");
    }

    Ok(())
}

#[test]
fn resolve_committed_row_returns_ok_none_on_tombstone_and_truncate() -> Result<()> {
    use std::sync::Arc;

    use postberg_engine::Coordinator;
    use postberg_iceberg::LocalFsCatalog;
    use postberg_index::InMemoryPkIndex;
    use postberg_pg::Column;
    use postberg_pg::Relation;

    let dir = tempdir().unwrap();
    let rel = Relation {
        id: 42,
        namespace: "public".into(),
        name: "t".into(),
        identity: b'd',
        columns: vec![
            Column {
                name: "id".into(),
                oid: 23,
                typmod: -1,
                key: true,
                id: 1,
                attnum: 1,
                initial_default: None,
            },
            Column {
                name: "val".into(),
                oid: 25,
                typmod: -1,
                key: false,
                id: 2,
                attnum: 2,
                initial_default: None,
            },
        ],
        attnum_field_ids: BTreeMap::new(),
        relfilenode: None,
        pk_attnums: Vec::new(),
    };
    let catalog = Arc::new(LocalFsCatalog::new(dir.path().join("cat"))?);
    let index = Arc::new(InMemoryPkIndex::default());
    let mut coord = Coordinator::open(catalog, index, Some(rel), "slot", 3)?;
    coord.insert(vec![V::I32(1), V::Text("live".into())])?;
    assert_eq!(
        coord.resolve_committed_row(&vec![V::I32(1), V::Null])?,
        Some(vec![V::I32(1), V::Text("live".into())])
    );
    // Tombstone in active buffer MUST return Ok(None), NOT Err("TOAST after tombstone")!
    coord.delete(&vec![V::I32(1), V::Null])?;
    assert_eq!(
        coord.resolve_committed_row(&vec![V::I32(1), V::Null])?,
        None
    );

    // Committed row followed by pending delete in buffer must also return Ok(None).
    coord.insert(vec![V::I32(2), V::Text("committed".into())])?;
    coord.flush(10, postberg_engine::Crash::None)?;
    assert_eq!(
        coord.resolve_committed_row(&vec![V::I32(2), V::Null])?,
        Some(vec![V::I32(2), V::Text("committed".into())])
    );
    coord.delete(&vec![V::I32(2), V::Null])?;
    assert_eq!(
        coord.resolve_committed_row(&vec![V::I32(2), V::Null])?,
        None
    );

    // Truncate flag returns Ok(None) cleanly.
    coord.insert(vec![V::I32(3), V::Text("tr".into())])?;
    coord.flush(20, postberg_engine::Crash::None)?;
    coord.truncate();
    assert_eq!(
        coord.resolve_committed_row(&vec![V::I32(3), V::Null])?,
        None
    );
    Ok(())
}

#[test]
fn reverse_attnum_composite_pk_encodes_in_pk_index_order_and_rejects_reorder() -> Result<()> {
    use postberg_pg::CatalogColumnInfo;
    use postberg_pg::CatalogRelationInfo;
    use postberg_pg::Column;
    use postberg_pg::Relation;
    use postberg_pg::validate_live_catalog_against_relation;

    // CREATE TABLE t (a INT, b INT, val TEXT, PRIMARY KEY (b, a))
    // Physical attnum order is (a=1, b=2), while PK index order is (b=2, a=1).
    let rel = Relation {
        id: 77,
        namespace: "public".into(),
        name: "rev_pk".into(),
        identity: b'd',
        columns: vec![
            Column {
                name: "a".into(),
                oid: 23,
                typmod: -1,
                key: true,
                id: 1,
                attnum: 1,
                initial_default: None,
            },
            Column {
                name: "b".into(),
                oid: 23,
                typmod: -1,
                key: true,
                id: 2,
                attnum: 2,
                initial_default: None,
            },
            Column {
                name: "val".into(),
                oid: 25,
                typmod: -1,
                key: false,
                id: 3,
                attnum: 3,
                initial_default: None,
            },
        ],
        attnum_field_ids: BTreeMap::from([(1, 1), (2, 2), (3, 3)]),
        relfilenode: Some(100),
        pk_attnums: vec![2, 1],
    };

    // Row (a=10, b=1) MUST sort BEFORE (a=2, b=2) because PK is (b, a), NOT (a, b).
    let k_10_1 = postberg_engine::key(&rel, &vec![V::I32(10), V::I32(1), V::Text("x".into())])?;
    let k_2_2 = postberg_engine::key(&rel, &vec![V::I32(2), V::I32(2), V::Text("y".into())])?;
    assert!(
        k_10_1 < k_2_2,
        "reverse-attnum composite PK (b, a) must order by b first, then a"
    );

    // Matching catalog validates cleanly; reordered PK (a, b) fails closed.
    let make_cat = |pk_attnums: Vec<i16>| CatalogRelationInfo {
        relid: 77,
        relfilenode: 100,
        identity: b'd',
        columns: vec![
            CatalogColumnInfo {
                attnum: 1,
                name: "a".into(),
                oid: 23,
                typmod: -1,
                key: true,
                not_null: true,
                has_default: false,
                has_missing: false,
                missing_val_text: None,
                xmin: 1,
            },
            CatalogColumnInfo {
                attnum: 2,
                name: "b".into(),
                oid: 23,
                typmod: -1,
                key: true,
                not_null: true,
                has_default: false,
                has_missing: false,
                missing_val_text: None,
                xmin: 1,
            },
            CatalogColumnInfo {
                attnum: 3,
                name: "val".into(),
                oid: 25,
                typmod: -1,
                key: false,
                not_null: false,
                has_default: false,
                has_missing: false,
                missing_val_text: None,
                xmin: 1,
            },
        ],
        pk_attnums,
    };
    validate_live_catalog_against_relation(&rel, &make_cat(vec![2, 1]))?;
    assert!(
        validate_live_catalog_against_relation(&rel, &make_cat(vec![1, 2])).is_err(),
        "reordering PK from (b, a) to (a, b) must fail closed"
    );
    Ok(())
}
