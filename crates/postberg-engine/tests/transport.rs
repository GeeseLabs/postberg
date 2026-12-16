// Copyright 2026 Postberg Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! HTTP and fencing faults run in a separate integration binary so
//! independent writers do not compete with the physical rebuild suite
//! for its process-wide memory budget.
use std::sync::Arc;

type Result<T = ()> = std::result::Result<T, exn::Exn>;
use postberg_engine::Coordinator;
use postberg_engine::Crash;
use postberg_engine::checkpoint::*;
use postberg_iceberg::IcebergCatalog;
use postberg_iceberg::LocalFsCatalog;
use postberg_iceberg::MemoryStore;
use postberg_iceberg::Store;
use postberg_iceberg::read_parquet;
use postberg_index::InMemoryPkIndex;
use postberg_pg::SlotObservation;
use serde_json::Value;
use serde_json::json;

mod common;
use common::*;

fn observed(confirmed: u64) -> SlotObservation {
    SlotObservation {
        confirmed,
        restart: Some(1),
        wal_status: Some("reserved".into()),
        invalidation_reason: None,
        safe_wal_size: None,
    }
}

// Faults occur after the server has read the complete HTTP request. The
// downstream commit always enters the same catalog CAS as normal writes.
struct Transport {
    cat: Arc<LocalFsCatalog>,
    rest: Arc<postberg_iceberg::RestCatalog>,
    server: Arc<tiny_http::Server>,
    fault: Arc<std::sync::atomic::AtomicU16>,
    arrived: std::sync::mpsc::Receiver<()>,
    release: std::sync::mpsc::Sender<()>,
    result: std::sync::mpsc::Receiver<bool>,
}
impl Drop for Transport {
    fn drop(&mut self) {
        self.server.unblock();
    }
}
impl Transport {
    fn new(dir: &std::path::Path) -> Result<Self> {
        use tiny_http::Header;
        use tiny_http::Response;
        use tiny_http::Server;
        let cat = Arc::new(LocalFsCatalog::new(dir)?);
        Coordinator::open(
            cat.clone(),
            Arc::new(InMemoryPkIndex::default()),
            Some(relation()),
            "slot",
            3,
        )?;
        let server = Arc::new(Server::http("127.0.0.1:0").unwrap());
        let base = format!("http://{}", server.server_addr());
        let rest = Arc::new(
            postberg_iceberg::RestCatalog::new(cat.store(), base.clone(), "events".into(), None)
                .governed(Some(postberg_iceberg::Retention::Postberg {
                    exclusion: postberg_iceberg::Exclusion::VerifiedCutover,
                    list_delete_granted: true,
                })),
        );
        let fault = Arc::new(std::sync::atomic::AtomicU16::new(0));
        let (tx, arrived) = std::sync::mpsc::channel();
        let (release, rx) = std::sync::mpsc::channel();
        let (done, result) = std::sync::mpsc::channel();
        let fixture = Self {
            cat: cat.clone(),
            rest,
            server: server.clone(),
            fault: fault.clone(),
            arrived,
            release,
            result,
        };
        let rx = Arc::new(std::sync::Mutex::new(rx));
        std::thread::spawn(move || {
            while let Ok(mut req) = server.recv() {
                let metadata = || {
                    json!({"metadata-location":"file:///metadata.json","metadata":cat.metadata().unwrap()}).to_string()
                };
                if req.method().as_str() == "GET" {
                    req.respond(Response::from_string(metadata())).unwrap();
                    continue;
                }
                let body: Value = serde_json::from_reader(req.as_reader()).unwrap();
                let mode = fault.swap(0, std::sync::atomic::Ordering::SeqCst);
                match mode {
                    302 | 307 => req
                        .respond(Response::empty(mode).with_header(
                            Header::from_bytes("Location", format!("{base}/events")).unwrap(),
                        ))
                        .unwrap(),
                    200 => req.respond(Response::from_string(metadata())).unwrap(),
                    201 => req
                        .respond(Response::from_string("<html>ok</html>"))
                        .unwrap(),
                    202 => req.respond(Response::empty(200)).unwrap(),
                    403 => req
                        .respond(
                            Response::from_string("<html>gateway</html>").with_status_code(403),
                        )
                        .unwrap(),
                    410 | 411 => {
                        let (code, kind) = if mode == 410 {
                            (400, "CommitFailedException")
                        } else {
                            (409, "GatewayException")
                        };
                        let reply = json!({"error":{"code":code,"type":kind,"message":"conflict"}});
                        req.respond(Response::from_string(reply.to_string()).with_status_code(409))
                            .unwrap();
                    }
                    409 | 499 => req.respond(Response::empty(mode)).unwrap(),
                    203 => {
                        cat.submit(&body).unwrap();
                        req.respond(Response::from_string(
                            json!({"metadata":cat.metadata().unwrap()}).to_string(),
                        ))
                        .unwrap();
                    }
                    505 => {
                        cat.submit(&body).unwrap();
                        tx.send(()).unwrap();
                        let (rx, reply) = (rx.clone(), metadata());
                        std::thread::spawn(move || {
                            rx.lock()
                                .unwrap()
                                .recv_timeout(std::time::Duration::from_secs(10))
                                .unwrap();
                            req.respond(Response::from_string(reply)).unwrap();
                        });
                    }
                    503 | 504 | 506 => {
                        let (tx, rx, done, cat) =
                            (tx.clone(), rx.clone(), done.clone(), cat.clone());
                        std::thread::spawn(move || {
                            let req = if mode != 503 {
                                // The gateway has already forwarded the full body.
                                req.respond(Response::empty(if mode == 506 { 409 } else { 504 }))
                                    .unwrap();
                                None
                            } else {
                                Some(req)
                            };
                            tx.send(()).unwrap();
                            rx.lock()
                                .unwrap()
                                .recv_timeout(std::time::Duration::from_secs(15))
                                .unwrap();
                            let result = cat.submit(&body);
                            if let Err(err) = &result {
                                assert!(
                                    postberg_iceberg::find_error::<
                                        postberg_iceberg::CatalogRejection,
                                    >(err)
                                    .is_some()
                                );
                            }
                            done.send(result.is_ok()).unwrap();
                            if let Some(req) = req {
                                req.respond(
                                    Response::from_string(
                                        json!({"metadata-location":"file:///metadata.json","metadata":cat.metadata().unwrap()}).to_string(),
                                    )
                                    .with_status_code(if result.is_ok() { 200 } else { 409 }),
                                )
                                .unwrap();
                            }
                        });
                    }
                    _ => match cat.submit(&body) {
                        Ok(()) => req.respond(Response::from_string(metadata())).unwrap(),
                        Err(err) => {
                            assert!(
                                postberg_iceberg::find_error::<postberg_iceberg::CatalogRejection>(
                                    &err
                                )
                                .is_some()
                            );
                            let error = json!({"error":{
                                "type":"CommitFailedException", "message":"requirement failed", "code":409
                            }});
                            req.respond(
                                Response::from_string(error.to_string()).with_status_code(409),
                            )
                            .unwrap();
                        }
                    },
                }
            }
        });
        Ok(fixture)
    }
    fn inject(&self, code: u16) {
        self.fault.store(code, std::sync::atomic::Ordering::SeqCst);
    }
}
#[test]
fn redirect_or_invalid_commit_response_cannot_advance_feedback() -> Result<()> {
    for fault in [302, 307, 200, 201, 202, 403, 409, 410, 411, 499] {
        let dir = tempfile::tempdir()?;
        let fixture = Transport::new(dir.path())?;
        let store = Arc::new(MemoryStore::default());
        let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
        let mut a = managed(
            fixture.rest.clone(),
            cp.clone(),
            Arc::new(InMemoryPkIndex::default()),
        )?;
        a.insert(row("p"))?;
        fixture.inject(fault);
        assert!(a.flush(10, Crash::None).is_err());
        let binding = cp.table("7:1").unwrap().binding;
        let p = cp.pending(&binding)?.unwrap();
        assert_eq!(p.expected_parent_snapshot_id, None);
        assert_eq!(cp.root().checkpointed_lsn, 0);
        assert_eq!(a.acknowledged(), 0);
        assert!(fixture.cat.load()?.is_none());
        let cp = Checkpoint::acquire_after_drain(store, &slot(), 2)?;
        fixture.inject(409);
        assert!(
            managed(
                fixture.rest.clone(),
                cp.clone(),
                Arc::new(InMemoryPkIndex::default())
            )
            .is_err()
        );
        assert!(cp.pending(&binding)?.is_some());
        let mut competing = fixture.cat.metadata()?;
        competing["last-sequence-number"] = json!(1);
        competing["current-snapshot-id"] = json!(42);
        competing["snapshots"] = json!([{"snapshot-id":42,"sequence-number":1}]);
        assert_eq!(p.classify(&competing), Outcome::Unknown);
        for parent in [json!(0), json!("bad"), Value::Null] {
            competing["snapshots"][0]["parent-snapshot-id"] = parent;
            assert_eq!(p.classify(&competing), Outcome::Unknown);
        }
        let b = managed(
            fixture.rest.clone(),
            cp.clone(),
            Arc::new(InMemoryPkIndex::default()),
        )?;
        assert_eq!(b.acknowledged(), 10);
        assert_eq!(p.classify(&fixture.cat.metadata()?), Outcome::Committed);
    }
    Ok(())
}
#[test]
fn bare_gateway_conflict_keeps_forwarded_proposal_pinned_until_recovery() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let fixture = Transport::new(dir.path())?;
    let store = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
    let mut c = managed(
        fixture.rest.clone(),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    c.insert(row("forwarded"))?;
    fixture.inject(506);
    assert!(c.flush(10, Crash::None).is_err());
    fixture
        .arrived
        .recv_timeout(std::time::Duration::from_secs(5))?;
    let binding = cp.table("7:1").unwrap().binding;
    let p = cp.pending(&binding)?.unwrap();
    assert!(cp.lease_pinned(&p.intent_id));
    assert!(cp.drain().is_err());
    assert!(fixture.cat.load()?.is_none());
    fixture.release.send(())?;
    assert!(
        fixture
            .result
            .recv_timeout(std::time::Duration::from_secs(5))?
    );
    let next = Checkpoint::acquire_fenced(store, &slot(), 2, Some(&observed(10)), |_| {
        Ok(fixture.rest.clone())
    })?;
    let cold = managed(
        fixture.rest.clone(),
        next.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    assert_eq!(cold.acknowledged(), 10);
    assert!(next.pending(&binding)?.is_none());
    assert_eq!(
        fixture.cat.metadata()?["snapshots"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    Ok(())
}

#[test]
fn invalid_slot_blocks_takeover_before_pending_catalog_replay() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let fixture = Transport::new(dir.path())?;
    let store = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
    let mut c = managed(
        fixture.rest.clone(),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    c.insert(row("p"))?;
    fixture.inject(504);
    assert!(c.flush(10, Crash::None).is_err());
    fixture
        .arrived
        .recv_timeout(std::time::Duration::from_secs(5))?;
    let before = store.get("memory://store/root.json")?;
    for observation in [
        observed(9),
        observed(11),
        SlotObservation {
            wal_status: Some("lost".into()),
            restart: None,
            ..observed(10)
        },
        SlotObservation {
            invalidation_reason: Some("wal_removed".into()),
            ..observed(10)
        },
    ] {
        let result =
            Checkpoint::acquire_fenced(store.clone(), &slot(), 2, Some(&observation), |_| {
                panic!("catalog touched")
            });
        assert!(result.err().unwrap().to_string().contains("slot"));
        assert_eq!(store.get("memory://store/root.json")?, before);
        assert!(fixture.cat.load()?.is_none());
    }
    fixture.release.send(())?;
    assert!(
        fixture
            .result
            .recv_timeout(std::time::Duration::from_secs(5))?
    );
    Ok(())
}

#[test]
fn delayed_http_post_loses_parent_cas_after_epoch_transfer() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let fixture = Transport::new(dir.path())?;
    let store = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
    let mut a = managed(
        fixture.rest.clone(),
        cp,
        Arc::new(InMemoryPkIndex::default()),
    )?;
    a.insert(row("p"))?;
    fixture.inject(503);
    let old = std::thread::spawn(move || a.flush(10, Crash::None));
    fixture
        .arrived
        .recv_timeout(std::time::Duration::from_secs(5))?;
    let cp = Checkpoint::acquire_fenced(store, &slot(), 2, Some(&observed(10)), |_| {
        Ok(fixture.rest.clone())
    })?;
    let mut b = managed(
        fixture.rest.clone(),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    b.insert(row("q"))?;
    b.flush(20, Crash::None)?;
    cp.checkpoint_only(20, [("7:1".into(), 2)].into())?;
    fixture.release.send(())?;
    assert!(
        !fixture
            .result
            .recv_timeout(std::time::Duration::from_secs(5))?
    );
    assert!(old.join().unwrap().is_err());
    assert_eq!(fixture.cat.metadata()?["current-snapshot-id"], b.state().id);
    assert_eq!(
        b.live()?.into_values().collect::<Vec<_>>(),
        [row("p"), row("q")]
    );
    assert_eq!(cp.root().checkpointed_lsn, 20);
    Ok(())
}
#[test]
fn negative_read_delayed_commit_and_expired_intermediate_stay_unknown() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let fixture = Transport::new(dir.path())?;
    let store = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
    let mut a = managed(
        fixture.rest.clone(),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    a.flush(10, Crash::None)?;
    a.insert(row("p"))?;
    fixture.inject(504);
    assert!(a.flush(20, Crash::None).is_err());
    let binding = cp.table("7:1").unwrap().binding;
    let p = cp.pending(&binding)?.unwrap();
    assert_eq!(p.classify(&fixture.rest.metadata()?), Outcome::Unknown);
    assert!(cp.drain().is_err());
    fixture.release.send(())?;
    assert!(
        fixture
            .result
            .recv_timeout(std::time::Duration::from_secs(5))?
    );
    assert_eq!(p.classify(&fixture.rest.metadata()?), Outcome::Committed);
    let mut external = Coordinator::open(
        fixture.rest.clone(),
        Arc::new(InMemoryPkIndex::default()),
        None,
        "slot",
        3,
    )?;
    let ready = external.plan()?.execute()?;
    external.finish(ready, Crash::None)?;
    assert_eq!(p.classify(&fixture.rest.metadata()?), Outcome::Committed);
    // Expire the intermediate snapshot in the fixture's persisted catalog.
    let mut meta = fixture.cat.metadata()?;
    meta["snapshots"]
        .as_array_mut()
        .unwrap()
        .retain(|s| s["snapshot-id"] != p.proposed_snapshot_id);
    std::fs::write(
        dir.path().join("metadata/v3.metadata.json"),
        serde_json::to_vec(&meta)?,
    )?;
    drop(a);
    drop(cp);
    assert!(
        Checkpoint::acquire_fenced(store.clone(), &slot(), 2, Some(&observed(10)), |_| Ok(
            fixture.rest.clone()
        ))
        .is_err()
    );
    assert_eq!(Checkpoint::next_epoch(&*store)?, 2);
    let cp = Checkpoint::acquire_after_drain(store, &slot(), 2)?;
    assert!(
        managed(
            fixture.rest.clone(),
            cp.clone(),
            Arc::new(InMemoryPkIndex::default())
        )
        .is_err()
    );
    assert_eq!(p.classify(&fixture.rest.metadata()?), Outcome::Unknown);
    assert!(cp.pending(&binding)?.is_some());
    assert!(cp.lease_pinned(&p.intent_id));
    Ok(())
}
#[test]
fn takeover_wins_before_original_writer_processes_conflict() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let fixture = Transport::new(dir.path())?;
    let store = Arc::new(MemoryStore::default());
    let old = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
    let mut c = managed(
        fixture.rest.clone(),
        old.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    c.insert(row("only"))?;
    assert!(c.flush(10, Crash::BeforeCatalog).is_err());
    let binding = old.table("7:1").unwrap().binding;
    let p = old.pending(&binding)?.unwrap();
    fixture.inject(505);
    let rest = fixture.rest.clone();
    let handoff = std::thread::spawn(move || {
        Checkpoint::acquire_fenced(store, &slot(), 2, Some(&observed(10)), |_| Ok(rest.clone()))
    });
    fixture
        .arrived
        .recv_timeout(std::time::Duration::from_secs(5))?;
    let outcome = old.post(&p, &*fixture.rest)?;
    // The conflict came from an identical replay that already won.
    assert_eq!(outcome, Outcome::Committed);
    assert!(old.finish(&p, outcome).is_err());
    fixture.release.send(())?;
    let new = handoff.join().unwrap()?;
    assert!(new.lease_pinned(&p.intent_id));
    let cold = managed(
        fixture.rest.clone(),
        new.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    assert_eq!(cold.acknowledged(), 10);
    assert!(new.pending(&binding)?.is_none());
    let meta = fixture.cat.metadata()?;
    assert_eq!(meta["snapshots"].as_array().unwrap().len(), 1);
    let store = fixture.cat.store();
    let list = records(&*store, &meta["snapshots"][0]["manifest-list"])?;
    let entries = records(&*store, &list[0]["manifest_path"])?;
    let batch = read_parquet(store.get(entries[0]["data_file"]["file_path"].as_str().unwrap())?)?;
    assert_eq!(batch[0].num_rows(), 1);
    assert_eq!(relation().row(&batch[0], 0)?, row("only"));
    Ok(())
}

#[test]
fn missing_location_on_committed_response_requires_reconciliation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let fixture = Transport::new(dir.path())?;
    let store = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(store.clone(), &slot(), 1)?;
    let mut c = managed(
        fixture.rest.clone(),
        cp.clone(),
        Arc::new(InMemoryPkIndex::default()),
    )?;
    c.insert(row("once"))?;
    fixture.inject(203);
    assert!(c.flush(10, Crash::None).is_err());
    assert_eq!(cp.root().checkpointed_lsn, 0);
    assert!(cp.pending(&cp.table("7:1").unwrap().binding)?.is_some());
    let cp = Checkpoint::acquire_fenced(store, &slot(), 2, Some(&observed(10)), |_| {
        Ok(fixture.rest.clone())
    })?;
    let cold = managed(
        fixture.rest.clone(),
        cp,
        Arc::new(InMemoryPkIndex::default()),
    )?;
    assert_eq!(cold.acknowledged(), 10);
    assert_eq!(
        fixture.cat.metadata()?["snapshots"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    Ok(())
}
