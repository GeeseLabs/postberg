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
use std::sync::Arc;
use std::sync::Barrier;
use std::thread;

type Result<T = ()> = std::result::Result<T, exn::Exn>;
use postberg_engine::*;
use postberg_iceberg::IcebergCatalog;
use postberg_iceberg::LocalFsCatalog;
use postberg_iceberg::read_parquet;
use postberg_iceberg::read_positions;
use postberg_iceberg::read_puffin;
use postberg_index::EncodedPk;
use postberg_index::InMemoryPkIndex;
use postberg_index::LsmPkIndex;
use postberg_index::PkIndex;
use postberg_pg::Column;
use postberg_pg::PgTuple;
use postberg_pg::PgValue as V;
use postberg_pg::Relation;

fn relation() -> Relation {
    Relation {
        id: 10,
        name: "events".into(),
        namespace: "public".into(),
        identity: b'd',
        columns: [("id", 20), ("version", 23), ("payload", 25)]
            .into_iter()
            .enumerate()
            .map(|(i, (name, oid))| Column {
                id: i as i32 + 1,
                name: name.into(),
                oid,
                key: i == 0,
                typmod: -1,
                attnum: 0,
                initial_default: None,
            })
            .collect(),
        attnum_field_ids: Default::default(),
        relfilenode: None,
        pk_attnums: Vec::new(),
    }
}
fn pk(n: i64) -> EncodedPk {
    EncodedPk::default().i64(n)
}
fn row(n: i64, v: i32) -> PgTuple {
    vec![V::I64(n), V::I32(v), V::Text(format!("body-{n}-{v}"))]
}
fn toast(n: i64, v: i32) -> PgTuple {
    vec![V::I64(n), V::I32(v), V::Unchanged]
}
fn open(cat: Arc<LocalFsCatalog>, idx: Arc<dyn PkIndex>, v: u8) -> Result<Coordinator> {
    Ok(Coordinator::open(cat, idx, Some(relation()), "events", v)?)
}
#[test]
fn coalescing_and_toast_priority() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let mut c = open(cat.clone(), Arc::new(InMemoryPkIndex::default()), 3)?;
    c.insert(row(1, 2))?;
    c.update(toast(1, 3), Some(&row(1, 1)), false)?;
    c.insert(row(2, 1))?;
    c.delete(&row(2, 1))?;
    assert!(c.update(toast(2, 2), None, false).is_err());
    c.flush(1, Crash::None)?;
    let mut expected = row(1, 3);
    expected[2] = row(1, 1)[2].clone();
    assert_eq!(physical(&cat)?, [(1, expected)].into());
    c.delete(&row(1, 1))?;
    c.insert(row(1, 4))?;
    c.update(row(1, 5), None, false)?;
    c.flush(2, Crash::None)?;
    assert_eq!(physical(&cat)?, [(1, row(1, 5))].into());
    Ok(())
}

// Independent of the coordinator's scan and its index. Read every live physical
// object and decode complete Puffin footers, not just the selected byte ranges.
fn physical(cat: &LocalFsCatalog) -> Result<BTreeMap<i64, PgTuple>> {
    let s = cat.load()?.unwrap();
    let store = cat.store();
    let rel: Relation = serde_json::from_value(s.relation)?;
    let mut live = BTreeMap::new();
    for f in s.files.values() {
        let mut mask = Default::default();
        if let Some(d) = &f.delete {
            let b = store.get(&d.path)?;
            let mut vectors = if s.version == 3 {
                read_puffin(&b)?
            } else {
                read_positions(b)?
            };
            mask = vectors.remove(&f.path).unwrap();
        }
        let mut pos = 0;
        for b in read_parquet(store.get(&f.path)?)? {
            for i in 0..b.num_rows() {
                if !mask.contains(pos) {
                    let row = rel.row(&b, i)?;
                    let V::I64(id) = row[0] else { panic!() };
                    assert!(live.insert(id, row).is_none(), "duplicate key {id}");
                }
                pos += 1;
            }
        }
        assert_eq!(pos, f.count);
    }
    Ok(live)
}

#[test]
fn concurrent_updates_deletes_and_remap() -> Result<()> {
    for version in [2, 3] {
        let dir = tempfile::tempdir()?;
        let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
        let idx = Arc::new(InMemoryPkIndex::default());
        let mut c = open(cat.clone(), idx.clone(), version)?;
        for i in [7, 1, 5, 3] {
            c.insert(row(i, 1))?
        }
        c.flush(10, Crash::None)?;
        for i in [2, 6, 4] {
            c.insert(row(i, 1))?
        }
        c.delete(&row(1, 1))?;
        c.flush(20, Crash::None)?;
        let plan = c.plan()?;
        let gate = Arc::new(Barrier::new(2));
        let join = gate.clone();
        let worker = thread::spawn(move || {
            let ready = plan.execute().unwrap();
            join.wait();
            ready
        });
        c.update(toast(5, 2), None, false)?;
        c.delete(&row(2, 1))?;
        c.flush(30, Crash::None)?;
        let files = &c.state().files;
        assert_eq!(
            files[&1].delete.as_ref().unwrap().path,
            files[&2].delete.as_ref().unwrap().path
        );
        c.update(row(7, 3), None, false)?;
        c.flush(40, Crash::None)?;
        gate.wait();
        c.finish(worker.join().unwrap(), Crash::None)?;
        let mut changed = row(5, 1);
        changed[1] = V::I32(2);
        assert_eq!(
            physical(&cat)?,
            [
                (3, row(3, 1)),
                (4, row(4, 1)),
                (5, changed),
                (6, row(6, 1)),
                (7, row(7, 3))
            ]
            .into()
        );
        let results = idx.get_batch(10, &[pk(2), pk(3), pk(5), pk(7)])?;
        assert!(results[0].is_none());
        assert_eq!(results[1].unwrap().file_id, c.state().next_file);
        assert_eq!(results[2].unwrap().commit_lsn, 30);
        assert_eq!(results[3].unwrap().commit_lsn, 40);
    }
    Ok(())
}

#[test]
fn durable_restart_at_every_boundary() -> Result<()> {
    for fault in [Crash::BeforeCatalog, Crash::AfterCatalog, Crash::AfterIndex] {
        let dir = tempfile::tempdir()?;
        let cat = Arc::new(LocalFsCatalog::new(dir.path().join("table"))?);
        let db = dir.path().join("index");
        {
            let idx = Arc::new(LsmPkIndex::open(&db)?);
            let mut c = open(cat.clone(), idx.clone(), 3)?;
            c.insert(row(1, 0))?;
            c.flush(10, Crash::None)?;
            c.update(row(1, 1), None, false)?;
            assert!(c.flush(20, fault).is_err());
            assert_eq!(c.acknowledged(), 10);
            assert_eq!(
                idx.committed_lsn(10)?,
                if fault == Crash::AfterIndex { 20 } else { 10 }
            );
            assert_eq!(
                cat.load()?.unwrap().lsn,
                if fault == Crash::BeforeCatalog {
                    10
                } else {
                    20
                }
            );
        }
        let idx = Arc::new(LsmPkIndex::open(&db)?);
        let mut c = open(cat.clone(), idx.clone(), 3)?;
        c.update(row(1, 1), None, false)?;
        c.flush(20, Crash::None)?;
        assert_eq!(c.state().sequence, 2);
        assert_eq!(c.acknowledged(), 20);
        assert_eq!(physical(&cat)?, [(1, row(1, 1))].into());
        let ready = c.plan()?.execute()?;
        assert!(c.finish(ready, Crash::AfterCatalog).is_err());
        c.recover()?;
        assert_eq!(idx.cursor(10)?.snapshot, c.state().id);
        c.update(toast(1, 2), None, false)?;
        c.flush(30, Crash::None)?;
        assert_eq!(physical(&cat)?[&1][2], row(1, 1)[2]);
    }
    Ok(())
}
#[test]
fn ddl_and_truncate() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let idx = Arc::new(InMemoryPkIndex::default());
    let mut c = open(cat.clone(), idx.clone(), 3)?;
    c.insert(row(1, 7))?;
    c.flush(1, Crash::None)?;
    let mut rel = relation();
    rel.columns[1].oid = 20;
    rel.columns.pop();
    c.evolve(rel.clone())?;
    c.flush(2, Crash::None)?;
    rel.columns.push(relation().columns.pop().unwrap());
    c.evolve(rel.clone())?;
    c.flush(3, Crash::None)?;
    assert_eq!(c.relation().columns[2].id, 4);
    assert_eq!(c.live()?[&pk(1)], vec![V::I64(1), V::I64(7), V::Null]);
    rel.columns[1].oid = 25;
    assert!(c.evolve(rel).is_err());
    c.truncate();
    c.flush(4, Crash::None)?;
    assert!(c.state().files.is_empty());
    assert_eq!(idx.get_batch(10, &[pk(1)])?, [None]);
    Ok(())
}
#[test]
fn catalog_compare_and_swap() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let mut a = open(cat.clone(), Arc::new(InMemoryPkIndex::default()), 3)?;
    let mut b = open(cat.clone(), Arc::new(InMemoryPkIndex::default()), 3)?;
    a.insert(row(1, 0))?;
    b.insert(row(2, 0))?;
    a.flush(1, Crash::None)?;
    assert!(b.flush(2, Crash::None).is_err());
    b.recover()?;
    assert_eq!(b.live()?, a.live()?);
    Ok(())
}
#[test]
fn randomized_physical_oracle() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let mut c = open(cat.clone(), Arc::new(InMemoryPkIndex::default()), 3)?;
    let mut seed = 0x123456789abcdefu64;
    let mut rng = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let mut reference = BTreeMap::<i64, PgTuple>::new();
    for lsn in 1..=240 {
        let compact = lsn % 7 == 0;
        let plan = if compact { Some(c.plan()?) } else { None };
        let fault = match rng() % 13 {
            0 => Crash::BeforeCatalog,
            1 => Crash::AfterCatalog,
            2 => Crash::AfterIndex,
            _ => Crash::None,
        };
        let mut next = reference.clone();
        for _ in 0..8 {
            let n = (rng() % 40) as i64 - 20;
            let v = rng() as i32;
            match (next.get_mut(&n), rng() % 4) {
                (None, _) => {
                    let r = row(n, v);
                    c.insert(r.clone())?;
                    next.insert(n, r);
                }
                (Some(_), 0) => {
                    c.delete(&row(n, v))?;
                    next.remove(&n);
                }
                (Some(r), 1) => {
                    *r = row(n, v);
                    c.update(r.clone(), None, false)?
                }
                (Some(r), _) => {
                    r[1] = V::I32(v);
                    c.update(toast(n, v), None, false)?
                }
            }
        }
        let result = c.flush(lsn, fault);
        if fault == Crash::None {
            result?;
            if let Some(p) = plan {
                c.finish(p.execute()?, Crash::None)?
            }
        } else {
            assert!(result.is_err());
            c.recover()?
        }
        if fault != Crash::BeforeCatalog {
            reference = next
        }
        if lsn % 31 == 0 {
            c = open(cat.clone(), Arc::new(InMemoryPkIndex::default()), 3)?
        }
        assert_eq!(physical(&cat)?, reference, "at lsn {lsn}");
    }
    Ok(())
}

#[test]
fn checkpoint_catchup_ignores_untouched_objects() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path().join("table"))?);
    let idx = Arc::new(LsmPkIndex::open(dir.path().join("index"))?);
    let mut c = open(cat.clone(), idx.clone(), 3)?;
    c.insert(row(1, 0))?;
    c.insert(row(2, 0))?;
    c.flush(1, Crash::None)?;
    c.insert(row(3, 0))?;
    c.flush(2, Crash::None)?;
    let cp = dir.path().join("checkpoint");
    idx.export(&cp)?;
    c.delete(&row(1, 0))?;
    c.update(row(2, 1), None, false)?;
    c.flush(3, Crash::None)?;
    c.update(row(2, 2), None, false)?;
    c.insert(row(4, 2))?;
    c.flush(4, Crash::None)?;
    let untouched = c.state().files[&2].path.strip_prefix("file://").unwrap();
    let hidden = dir.path().join("unavailable");
    std::fs::rename(untouched, &hidden)?;
    let restored = Arc::new(LsmPkIndex::restore(&cp, &dir.path().join("restored"))?);
    let recovered = open(cat, restored.clone(), 3)?;
    std::fs::rename(hidden, untouched)?;
    assert_eq!(recovered.acknowledged(), 4);
    let keys = [pk(1), pk(2), pk(3), pk(4)];
    assert_eq!(idx.get_batch(10, &keys)?, restored.get_batch(10, &keys)?);
    Ok(())
}

#[test]
fn rekey_preserves_toast_and_truncate_invalidates_plan() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cat = Arc::new(LocalFsCatalog::new(dir.path())?);
    let mut c = open(cat.clone(), Arc::new(InMemoryPkIndex::default()), 3)?;
    c.insert(row(3, 1))?;
    c.flush(1, Crash::None)?;
    c.update(toast(4, 2), Some(&vec![V::I64(3), V::Null, V::Null]), true)?;
    c.flush(2, Crash::None)?;
    assert_eq!(
        physical(&cat)?,
        [(4, vec![V::I64(4), V::I32(2), V::Text("body-3-1".into())])].into()
    );
    let plan = c.plan()?;
    c.truncate();
    c.insert(row(1, 3))?;
    c.flush(3, Crash::None)?;
    let ready = plan.execute()?;
    assert!(!c.can_finish(&ready));
    assert!(c.finish(ready, Crash::None).is_err());
    assert_eq!(physical(&cat)?, [(1, row(1, 3))].into());
    Ok(())
}
