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

use goose_iceberg_catalog::Catalog as _;
use goose_iceberg_catalog::CatalogError;
use goose_iceberg_catalog::MANAGED_BY_GOOSEFLOW;
use goose_iceberg_catalog::MANAGED_BY_POSTBERG;
use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::TableIdent;
use postberg_iceberg::CatalogRejection;
use postberg_iceberg::IcebergCatalog;
use postberg_iceberg::LocalFsCatalog;
use postberg_iceberg::LocalStore;
use postberg_iceberg::RestCatalog;
use postberg_iceberg::S3CasCatalog;
use postberg_iceberg::State;
use postberg_iceberg::Store;
use postberg_iceberg::commit_request;
use postberg_iceberg::expire_snapshots_request;
use postberg_iceberg::find_error;
use postberg_iceberg::rest_create_table_payload;
use postberg_iceberg::s3_tables_create_table_payload;
use serde_json::json;

type TestResult<T = ()> = std::result::Result<T, exn::Exn>;

fn open_local_s3_cas(
    root: &std::path::Path,
    namespace: &str,
    table: &str,
) -> TestResult<S3CasCatalog> {
    let warehouse_store = Arc::new(LocalStore::new(root)?);
    let warehouse = warehouse_store.root().to_owned();
    let catalog = S3CasCatalog::from_stores(
        &warehouse,
        namespace,
        table,
        warehouse_store,
        |table_location| {
            let path = table_location
                .strip_prefix("file://")
                .expect("file:// table location");
            Ok(Arc::new(LocalStore::new(std::path::Path::new(path))?))
        },
    )?;
    Ok(catalog)
}

fn initial_state(version: u8) -> State {
    State {
        version,
        slot: "postberg_slot".into(),
        schema: json!({
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"},
                {"id": 2, "name": "name", "required": false, "type": "string"}
            ],
            "identifier-field-ids": [1]
        }),
        last_column: 2,
        ..Default::default()
    }
}

#[test]
fn s3_cas_prepare_commit_reload_schema_evolution_and_expire() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let catalog = open_local_s3_cas(dir.path(), "analytics.prod", "orders")?;

    // Uninitialized table returns Null metadata and None state.
    assert!(catalog.metadata()?.is_null());
    assert!(catalog.load()?.is_none());

    let mut state = initial_state(3);
    catalog.prepare(&state)?;
    // Re-running prepare is idempotent.
    catalog.prepare(&state)?;

    let (meta0, loc0) = catalog.metadata_with_location()?;
    assert_eq!(meta0["format-version"], 3);
    assert_eq!(meta0["location"], catalog.table_location());
    assert_eq!(
        meta0["properties"][MANAGED_BY_PROPERTY],
        MANAGED_BY_POSTBERG
    );
    assert!(
        loc0.as_deref()
            .is_some_and(|p| p.contains("/metadata/v00001-") && p.ends_with(".metadata.json")),
        "unexpected initial metadata location: {loc0:?}"
    );

    // Commit three sequential snapshots.
    let mut prev = 0u64;
    let mut snap_ids = Vec::new();
    for seq in 1..=3u64 {
        state = state.successor();
        state.lsn = seq * 100;
        state.allocate(&catalog.metadata()?)?;
        catalog.commit(prev, &state, "append")?;
        prev = state.id;
        snap_ids.push(state.id);
    }

    // Evolve schema (add a v3 column with initial-default) and commit snapshot 4.
    state = state.successor();
    state.lsn = 400;
    state.epoch = 1;
    state.last_column = 3;
    state.schema = json!({
        "type": "struct",
        "schema-id": 1,
        "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "name", "required": false, "type": "string"},
            {
                "id": 3,
                "name": "status",
                "required": false,
                "type": "string",
                "initial-default": "active",
                "write-default": "active"
            }
        ],
        "identifier-field-ids": [1]
    });
    state.allocate(&catalog.metadata()?)?;
    catalog.commit(prev, &state, "append")?;
    snap_ids.push(state.id);

    // Reload through goose-iceberg-catalog directly to verify exact on-store layout & metadata
    // validity.
    let ident = TableIdent::new(Namespace::new(["analytics", "prod"]).unwrap(), "orders").unwrap();
    let loaded = catalog.inner().load_table(&ident).unwrap();
    assert_eq!(loaded.pointer.metadata_version, 5);
    assert_eq!(loaded.metadata.format(), 3);
    assert!(loaded.pointer.previous_metadata_location.is_some());

    // Reload through Postberg's IcebergCatalog trait.
    let postberg_state = catalog.load()?.expect("committed state");
    assert_eq!(postberg_state.id, snap_ids[3]);
    assert_eq!(postberg_state.lsn, 400);
    assert_eq!(postberg_state.sequence, 4);

    // Expire older snapshots via conditional remove-snapshots commit.
    let meta = catalog.metadata()?;
    assert!(
        meta["metadata-log"]
            .as_array()
            .is_some_and(|entries| entries.len() == 4)
    );
    let expire_req = expire_snapshots_request(&meta, &snap_ids[..2])?;
    catalog.submit(&expire_req)?;
    let updated = catalog.metadata()?;
    let remaining: Vec<u64> = updated["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["snapshot-id"].as_u64().unwrap())
        .collect();
    assert_eq!(remaining, snap_ids[2..]);
    Ok(())
}

#[test]
fn s3_cas_concurrent_writer_conflict_returns_catalog_rejection() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let writer_a = open_local_s3_cas(dir.path(), "public", "items")?;
    let writer_b = open_local_s3_cas(dir.path(), "public", "items")?;

    let mut state_a = initial_state(3);
    writer_a.prepare(&state_a)?;

    let meta_before = writer_a.metadata()?;
    state_a = state_a.successor();
    state_a.lsn = 10;
    state_a.allocate(&meta_before)?;
    let req_a = commit_request(
        writer_a.store().as_ref(),
        &meta_before,
        0,
        &state_a,
        "append",
    )?;

    let mut state_b = initial_state(3);
    state_b = state_b.successor();
    state_b.lsn = 20;
    state_b.allocate(&meta_before)?;
    let req_b = commit_request(
        writer_b.store().as_ref(),
        &meta_before,
        0,
        &state_b,
        "append",
    )?;

    writer_a.submit(&req_a)?;
    let err = writer_b.submit(&req_b).unwrap_err();
    assert!(
        find_error::<CatalogRejection>(&err).is_some(),
        "expected CatalogRejection on CAS conflict, got: {err}"
    );
    assert_eq!(writer_a.load()?.unwrap().id, state_a.id);
    Ok(())
}

#[test]
fn s3_cas_over_http_mock_s3_enforces_conditional_if_match_and_cleans_orphans() -> TestResult<()> {
    use std::collections::BTreeMap;
    use std::io::Read;
    use std::io::Write;
    use std::net::TcpListener;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use postberg_iceberg::AwsCredentials;
    use postberg_iceberg::S3Session;
    use postberg_iceberg::S3Store;
    use sha2::Digest;
    use sha2::Sha256;

    type MockObjectMap = Arc<Mutex<BTreeMap<String, (Vec<u8>, String)>>>;
    let objects: MockObjectMap = Arc::new(Mutex::new(BTreeMap::new()));
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    listener.set_nonblocking(true)?;
    let stop = Arc::new(AtomicBool::new(false));
    let server_objects = objects.clone();
    let server_stop = stop.clone();

    let server = std::thread::spawn(move || {
        while !server_stop.load(Ordering::Acquire) {
            let Ok((mut stream, _)) = listener.accept() else {
                std::thread::sleep(std::time::Duration::from_millis(2));
                continue;
            };
            stream.set_nonblocking(false).unwrap();
            let mut buf = Vec::new();
            let mut chunk = [0u8; 4096];
            let header_end = loop {
                let n = stream.read(&mut chunk).unwrap_or(0);
                if n == 0 {
                    break None;
                }
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break Some(pos + 4);
                }
            };
            let Some(header_end) = header_end else {
                continue;
            };
            let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
            let mut lines = head.lines();
            let req_line = lines.next().unwrap_or("");
            let mut parts = req_line.split_whitespace();
            let method = parts.next().unwrap_or("");
            let path = parts.next().unwrap_or("/");
            let key = path.split('?').next().unwrap_or(path).to_owned();
            let mut content_len = 0usize;
            let mut if_match: Option<String> = None;
            let mut if_none_match: Option<String> = None;
            for line in lines {
                if let Some((k, v)) = line.split_once(':') {
                    let k_low = k.trim().to_ascii_lowercase();
                    let v = v.trim().to_owned();
                    match k_low.as_str() {
                        "content-length" => content_len = v.parse().unwrap_or(0),
                        "if-match" => if_match = Some(v),
                        "if-none-match" => if_none_match = Some(v),
                        _ => {}
                    }
                }
            }
            while buf.len() < header_end + content_len {
                let n = stream.read(&mut chunk).unwrap_or(0);
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);
            }
            let body = buf[header_end..header_end + content_len].to_vec();

            let mut store = server_objects.lock().unwrap();
            let (status, etag, resp_body): (&str, Option<String>, Vec<u8>) = match method {
                "GET" => match store.get(&key) {
                    Some((data, tag)) => ("200 OK", Some(tag.clone()), data.clone()),
                    None => ("404 Not Found", None, Vec::new()),
                },
                "PUT" => {
                    let existing_tag = store.get(&key).map(|(_, t)| t.as_str());
                    if if_none_match.as_deref() == Some("*") && existing_tag.is_some() {
                        ("412 Precondition Failed", None, Vec::new())
                    } else if if_match.is_some() && existing_tag.is_none() {
                        // Mirror AWS S3 returning 404 NoSuchKey on PutObject If-Match for a missing
                        // key.
                        (
                            "404 Not Found",
                            None,
                            b"<Error><Code>NoSuchKey</Code></Error>".to_vec(),
                        )
                    } else if let Some(expected) = if_match.as_deref()
                        && existing_tag != Some(expected)
                    {
                        ("412 Precondition Failed", None, Vec::new())
                    } else {
                        let tag = format!("\"{}\"", hex::encode(Sha256::digest(&body)));
                        store.insert(key, (body, tag.clone()));
                        ("200 OK", Some(tag), Vec::new())
                    }
                }
                "DELETE" => {
                    store.remove(&key);
                    ("204 No Content", None, Vec::new())
                }
                _ => ("405 Method Not Allowed", None, Vec::new()),
            };
            drop(store);

            let mut resp = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n",
                resp_body.len()
            );
            if let Some(tag) = etag {
                resp.push_str(&format!("ETag: {tag}\r\n"));
            }
            resp.push_str("\r\n");
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.write_all(&resp_body);
        }
    });

    let endpoint = format!("http://{addr}");
    let make_store = |loc: &str| -> postberg_iceberg::Result<Arc<dyn Store>> {
        let ep = endpoint.clone();
        let make_session = move || {
            Ok(S3Session {
                endpoint: Some(ep.clone()),
                region: "us-east-1".into(),
                credentials: AwsCredentials {
                    access_key_id: "test".into(),
                    secret_access_key: "test".into(),
                    session_token: None,
                    expiration_ms: None,
                },
            })
        };
        Ok(Arc::new(S3Store::with_refresh(
            loc,
            make_session()?,
            make_session,
        )?))
    };

    let warehouse = "s3://test-bucket/wh";
    let cat_a = S3CasCatalog::from_stores(
        warehouse,
        "public",
        "items",
        make_store(warehouse)?,
        make_store,
    )?;
    let cat_b = S3CasCatalog::from_stores(
        warehouse,
        "public",
        "items",
        make_store(warehouse)?,
        make_store,
    )?;

    let mut state_a = initial_state(3);
    cat_a.prepare(&state_a)?;

    let meta0 = cat_a.metadata()?;
    state_a = state_a.successor();
    state_a.lsn = 50;
    state_a.allocate(&meta0)?;
    let req_a = commit_request(cat_a.store().as_ref(), &meta0, 0, &state_a, "append")?;

    let mut state_b = initial_state(3);
    state_b = state_b.successor();
    state_b.lsn = 60;
    state_b.allocate(&meta0)?;
    let req_b = commit_request(cat_b.store().as_ref(), &meta0, 0, &state_b, "append")?;

    cat_a.submit(&req_a)?;
    let err = cat_b.submit(&req_b).unwrap_err();
    assert!(
        find_error::<CatalogRejection>(&err).is_some(),
        "expected CatalogRejection over HTTP Mock S3, got: {err}"
    );
    assert_eq!(cat_a.load()?.unwrap().id, state_a.id);

    // Verify the failed writer's staged metadata file was cleaned up (only v00001 + v00002 remain).
    let meta_files: Vec<String> = objects
        .lock()
        .unwrap()
        .keys()
        .filter(|k| k.ends_with(".metadata.json"))
        .cloned()
        .collect();
    assert_eq!(
        meta_files.len(),
        2,
        "unexpected metadata files: {meta_files:?}"
    );

    // Also verify AWS S3 404 NoSuchKey on If-Match maps cleanly to PreconditionConflict.
    let s3_store = make_store(warehouse)?;
    let missing_err = s3_store
        .put_if_match(
            &format!("{warehouse}/_catalog/tables/public/missing.json"),
            b"{}".to_vec(),
            "\"deadbeef\"",
        )
        .unwrap_err();
    assert!(
        find_error::<postberg_iceberg::PreconditionConflict>(&missing_err).is_some(),
        "expected PreconditionConflict for 404 NoSuchKey on If-Match, got: {missing_err}"
    );

    stop.store(true, Ordering::Release);
    let _ = server.join();
    Ok(())
}

#[test]
fn local_store_put_if_match_on_missing_key_returns_precondition_conflict() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let store = LocalStore::new(dir.path())?;
    let path = format!("{}/missing.json", store.root());
    let err = store
        .put_if_match(&path, b"{}".to_vec(), "deadbeef")
        .unwrap_err();
    assert!(
        find_error::<postberg_iceberg::PreconditionConflict>(&err).is_some(),
        "expected PreconditionConflict, got: {err}"
    );
    Ok(())
}

fn raw_table_metadata(
    location: &str,
    state: &State,
    managed_by: Option<&str>,
) -> serde_json::Value {
    let mut properties = serde_json::Map::new();
    if let Some(owner) = managed_by {
        properties.insert(
            MANAGED_BY_PROPERTY.to_owned(),
            serde_json::Value::String(owner.to_owned()),
        );
    }
    let mut meta = json!({
        "format-version": state.version,
        "table-uuid": uuid::Uuid::new_v4().to_string(),
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": 1_700_000_000_000u64,
        "last-column-id": state.last_column,
        "schemas": [state.schema],
        "current-schema-id": state.epoch,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "default-spec-id": 0,
        "last-partition-id": 999,
        "properties": properties,
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
        "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0,
        "refs": {}
    });
    if state.version == 3 {
        meta["next-row-id"] = json!(0);
    }
    meta
}

#[test]
fn created_tables_and_payload_builders_stamp_managed_by_postberg() -> TestResult<()> {
    use std::io::Read;
    use std::io::Write;
    use std::net::TcpListener;
    use std::sync::Mutex;

    let state = initial_state(3);

    // Offline payload builders for REST and S3 Tables carry goose.managed_by = "postberg".
    let rest_payload = rest_create_table_payload("orders", "s3://bucket/wh/orders", &state);
    assert_eq!(rest_payload["properties"]["format-version"], "3");
    assert_eq!(
        rest_payload["properties"][MANAGED_BY_PROPERTY],
        MANAGED_BY_POSTBERG
    );

    let s3_tables_payload = s3_tables_create_table_payload("orders", &state);
    assert_eq!(s3_tables_payload["properties"]["format-version"], "3");
    assert_eq!(
        s3_tables_payload["properties"][MANAGED_BY_PROPERTY],
        MANAGED_BY_POSTBERG
    );

    // LocalFsCatalog stamps goose.managed_by = "postberg" on create.
    let local_dir = tempfile::tempdir()?;
    let local_cat = LocalFsCatalog::new(local_dir.path())?;
    local_cat.prepare(&state)?;
    let local_meta = local_cat.metadata()?;
    assert_eq!(
        local_meta["properties"][MANAGED_BY_PROPERTY],
        MANAGED_BY_POSTBERG
    );

    // RestCatalog::prepare sends goose.managed_by = "postberg" on create and rejects foreign
    // existing tables fail-closed.
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let captured_create: Arc<Mutex<Option<serde_json::Value>>> = Arc::new(Mutex::new(None));
    let server_captured = captured_create.clone();
    let foreign_meta =
        raw_table_metadata("file:///tmp/foreign", &state, Some(MANAGED_BY_GOOSEFLOW));
    let created_meta = raw_table_metadata("file:///tmp/created", &state, Some(MANAGED_BY_POSTBERG));

    let server = std::thread::spawn(move || {
        // Expect 3 requests:
        // 1) GET /v1/namespaces/public/tables/orders -> 404
        // 2) POST /v1/namespaces/public/tables -> 200 (captures payload)
        // 3) GET /v1/namespaces/public/tables/foreign -> 200 with gooseflow owner
        for _ in 0..3 {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let mut buf = Vec::new();
            let mut chunk = [0u8; 4096];
            let header_end = loop {
                let n = stream.read(&mut chunk).unwrap_or(0);
                if n == 0 {
                    break None;
                }
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break Some(pos + 4);
                }
            };
            let Some(header_end) = header_end else {
                continue;
            };
            let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
            let mut lines = head.lines();
            let req_line = lines.next().unwrap_or("");
            let mut parts = req_line.split_whitespace();
            let method = parts.next().unwrap_or("");
            let path = parts.next().unwrap_or("/");
            let mut content_len = 0usize;
            for line in lines {
                if let Some((k, v)) = line.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    content_len = v.trim().parse().unwrap_or(0);
                }
            }
            while buf.len() < header_end + content_len {
                let n = stream.read(&mut chunk).unwrap_or(0);
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);
            }
            let body = &buf[header_end..header_end + content_len];
            let (status, resp_body) = match (method, path) {
                ("GET", "/v1/namespaces/public/tables/orders") => ("404 Not Found", Vec::new()),
                ("POST", "/v1/namespaces/public/tables") => {
                    let parsed: serde_json::Value = serde_json::from_slice(body).unwrap();
                    *server_captured.lock().unwrap() = Some(parsed);
                    let resp = json!({
                        "metadata-location": "file:///tmp/created/metadata/v1.metadata.json",
                        "metadata": created_meta,
                    });
                    ("200 OK", serde_json::to_vec(&resp).unwrap())
                }
                ("GET", "/v1/namespaces/public/tables/foreign") => {
                    let resp = json!({
                        "metadata-location": "file:///tmp/foreign/metadata/v1.metadata.json",
                        "metadata": foreign_meta,
                    });
                    ("200 OK", serde_json::to_vec(&resp).unwrap())
                }
                _ => ("404 Not Found", Vec::new()),
            };
            let resp_head = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                resp_body.len()
            );
            let _ = stream.write_all(resp_head.as_bytes());
            let _ = stream.write_all(&resp_body);
        }
    });

    let rest_dir = tempfile::tempdir()?;
    let rest_store = Arc::new(LocalStore::new(rest_dir.path())?);
    let base = format!("http://{addr}/v1/namespaces/public/tables");
    let rest_create = RestCatalog::new(rest_store.clone(), base.clone(), "orders".into(), None);
    rest_create.prepare(&state)?;

    let create_req = captured_create
        .lock()
        .unwrap()
        .clone()
        .expect("captured REST create request");
    assert_eq!(create_req["properties"]["format-version"], "3");
    assert_eq!(
        create_req["properties"][MANAGED_BY_PROPERTY],
        MANAGED_BY_POSTBERG
    );

    let rest_foreign = RestCatalog::new(rest_store, base, "foreign".into(), None);
    let err = rest_foreign.prepare(&state).unwrap_err();
    assert!(
        matches!(
            find_error::<CatalogError>(&err),
            Some(CatalogError::OwnershipConflict {
                managed_by,
                writer,
                ..
            }) if managed_by == MANAGED_BY_GOOSEFLOW && writer == MANAGED_BY_POSTBERG
        ),
        "expected OwnershipConflict on foreign REST table, got: {err}"
    );

    let _ = server.join();
    Ok(())
}

#[test]
fn s3_cas_upgrade_stamps_preexisting_unmanaged_table_on_next_commit() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let catalog = open_local_s3_cas(dir.path(), "public", "legacy_orders")?;
    let ident = TableIdent::new(Namespace::single("public").unwrap(), "legacy_orders").unwrap();

    // Seed a pre-v1.0 unmanaged table (no goose.managed_by property) directly in S3-CAS.
    catalog
        .inner()
        .create_namespace(&ident.namespace, std::collections::BTreeMap::new())
        .unwrap();
    let mut state = initial_state(3);
    let legacy_meta = raw_table_metadata(catalog.table_location(), &state, None);
    let raw_bytes = serde_json::to_vec(&legacy_meta)?;
    catalog
        .inner()
        .table_handle(ident.clone(), catalog.table_location())
        .unwrap()
        .compare_and_swap(None, &raw_bytes)
        .unwrap();

    let before = catalog.inner().load_table(&ident).unwrap();
    assert!(
        before.metadata.json()["properties"]
            .get(MANAGED_BY_PROPERTY)
            .is_none(),
        "pre-existing table must start unmanaged"
    );

    // Postberg accepts the unmanaged table in prepare() and stamps goose.managed_by on next commit.
    catalog.prepare(&state)?;
    state = state.successor();
    state.lsn = 100;
    state.allocate(&catalog.metadata()?)?;
    catalog.commit(0, &state, "append")?;

    let after = catalog.inner().load_table(&ident).unwrap();
    assert_eq!(
        after.metadata.json()["properties"][MANAGED_BY_PROPERTY],
        MANAGED_BY_POSTBERG
    );

    // Now that the table is stamped, ad-hoc mutations are fenced with OwnershipConflict.
    let err = catalog
        .inner()
        .commit_table(&ident, &after.etag, &after.metadata)
        .unwrap_err();
    assert!(
        matches!(
            err.downcast_ref::<CatalogError>(),
            Some(CatalogError::OwnershipConflict {
                managed_by,
                writer,
                ..
            }) if managed_by == MANAGED_BY_POSTBERG && writer == "adhoc"
        ),
        "expected OwnershipConflict after upgrade stamp, got: {err}"
    );
    Ok(())
}

#[test]
fn s3_cas_rejects_foreign_managed_table_fail_closed() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let catalog = open_local_s3_cas(dir.path(), "analytics", "flow_rollup")?;
    let ident = TableIdent::new(Namespace::single("analytics").unwrap(), "flow_rollup").unwrap();

    // Seed a GooseFlow-managed table directly in S3-CAS.
    catalog
        .inner()
        .create_namespace(&ident.namespace, std::collections::BTreeMap::new())
        .unwrap();
    let mut state = initial_state(3);
    let foreign_meta =
        raw_table_metadata(catalog.table_location(), &state, Some(MANAGED_BY_GOOSEFLOW));
    let raw_bytes = serde_json::to_vec(&foreign_meta)?;
    catalog
        .inner()
        .table_handle(ident.clone(), catalog.table_location())
        .unwrap()
        .with_write_origin(WriteOrigin::managed(MANAGED_BY_GOOSEFLOW))
        .compare_and_swap(None, &raw_bytes)
        .unwrap();

    // 1. prepare() fails closed with OwnershipConflict carrying owner and table context.
    let prep_err = catalog.prepare(&state).unwrap_err();
    assert!(
        matches!(
            find_error::<CatalogError>(&prep_err),
            Some(CatalogError::OwnershipConflict {
                table,
                managed_by,
                writer,
            }) if table == "analytics.flow_rollup"
                && managed_by == MANAGED_BY_GOOSEFLOW
                && writer == MANAGED_BY_POSTBERG
        ),
        "expected OwnershipConflict on prepare, got: {prep_err}"
    );
    assert!(prep_err.to_string().contains(MANAGED_BY_GOOSEFLOW));
    assert!(prep_err.to_string().contains("analytics.flow_rollup"));

    // 2. commit() fails closed with OwnershipConflict.
    state = state.successor();
    state.lsn = 42;
    state.allocate(&catalog.metadata()?)?;
    let commit_err = catalog.commit(0, &state, "append").unwrap_err();
    assert!(
        matches!(
            find_error::<CatalogError>(&commit_err),
            Some(CatalogError::OwnershipConflict {
                managed_by,
                writer,
                ..
            }) if managed_by == MANAGED_BY_GOOSEFLOW && writer == MANAGED_BY_POSTBERG
        ),
        "expected OwnershipConflict on commit, got: {commit_err}"
    );

    // 3. Direct submit() fails closed with OwnershipConflict.
    let submit_err = catalog
        .submit(&json!({"requirements": [], "updates": []}))
        .unwrap_err();
    assert!(
        matches!(
            find_error::<CatalogError>(&submit_err),
            Some(CatalogError::OwnershipConflict {
                table,
                managed_by,
                writer,
            }) if table == "analytics.flow_rollup"
                && managed_by == MANAGED_BY_GOOSEFLOW
                && writer == MANAGED_BY_POSTBERG
        ),
        "expected OwnershipConflict on submit, got: {submit_err}"
    );

    // Confirm the foreign table remained completely untouched.
    let loaded = catalog.inner().load_table(&ident).unwrap();
    assert_eq!(loaded.pointer.metadata_version, 1);
    assert_eq!(
        loaded.metadata.json()["properties"][MANAGED_BY_PROPERTY],
        MANAGED_BY_GOOSEFLOW
    );
    Ok(())
}

#[test]
fn s3_cas_fences_adhoc_commit_drop_rename_and_allows_postberg_origin() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let catalog = open_local_s3_cas(dir.path(), "public", "events")?;
    let ident = TableIdent::new(Namespace::single("public").unwrap(), "events").unwrap();
    let renamed = TableIdent::new(Namespace::single("public").unwrap(), "events_renamed").unwrap();

    let mut state = initial_state(3);
    catalog.prepare(&state)?;
    state = state.successor();
    state.lsn = 10;
    state.allocate(&catalog.metadata()?)?;
    catalog.commit(0, &state, "append")?;

    let loaded = catalog.inner().load_table(&ident).unwrap();
    assert_eq!(
        loaded.metadata.json()["properties"][MANAGED_BY_PROPERTY],
        MANAGED_BY_POSTBERG
    );

    // Ad-hoc S3CasCatalog::commit_table (default WriteOrigin::Adhoc) is rejected.
    let adhoc_commit_err = catalog
        .inner()
        .commit_table(&ident, &loaded.etag, &loaded.metadata)
        .unwrap_err();
    assert!(
        matches!(
            adhoc_commit_err.downcast_ref::<CatalogError>(),
            Some(CatalogError::OwnershipConflict {
                table,
                managed_by,
                writer,
            }) if table == "public.events"
                && managed_by == MANAGED_BY_POSTBERG
                && writer == "adhoc"
        ),
        "expected OwnershipConflict on ad-hoc commit_table, got: {adhoc_commit_err}"
    );

    // Ad-hoc S3CasCatalog::drop_table is rejected.
    let adhoc_drop_err = catalog.inner().drop_table(&ident, false).unwrap_err();
    assert!(
        matches!(
            adhoc_drop_err.downcast_ref::<CatalogError>(),
            Some(CatalogError::OwnershipConflict {
                table,
                managed_by,
                writer,
            }) if table == "public.events"
                && managed_by == MANAGED_BY_POSTBERG
                && writer == "adhoc"
        ),
        "expected OwnershipConflict on ad-hoc drop_table, got: {adhoc_drop_err}"
    );

    // Ad-hoc S3CasCatalog::rename_table is rejected.
    let adhoc_rename_err = catalog.inner().rename_table(&ident, &renamed).unwrap_err();
    assert!(
        matches!(
            adhoc_rename_err.downcast_ref::<CatalogError>(),
            Some(CatalogError::OwnershipConflict {
                managed_by,
                writer,
                ..
            }) if managed_by == MANAGED_BY_POSTBERG && writer == "adhoc"
        ),
        "expected OwnershipConflict on ad-hoc rename_table, got: {adhoc_rename_err}"
    );

    // Mismatched managed origin (e.g. GooseFlow) is also rejected.
    let foreign_commit_err = catalog
        .inner()
        .commit_table_with_origin(
            &ident,
            &loaded.etag,
            &loaded.metadata,
            &WriteOrigin::managed(MANAGED_BY_GOOSEFLOW),
        )
        .unwrap_err();
    assert!(
        matches!(
            foreign_commit_err.downcast_ref::<CatalogError>(),
            Some(CatalogError::OwnershipConflict {
                managed_by,
                writer,
                ..
            }) if managed_by == MANAGED_BY_POSTBERG && writer == MANAGED_BY_GOOSEFLOW
        ),
        "expected OwnershipConflict for foreign managed writer, got: {foreign_commit_err}"
    );

    // Authorized Managed("postberg") commit via S3CasCatalog::commit_table_with_origin succeeds.
    let committed = catalog
        .inner()
        .commit_table_with_origin(
            &ident,
            &loaded.etag,
            &loaded.metadata,
            &WriteOrigin::managed(MANAGED_BY_POSTBERG),
        )
        .unwrap();
    assert_eq!(
        committed.pointer.metadata_version,
        loaded.pointer.metadata_version + 1
    );

    // Postberg's own handle continues committing cleanly after the authorized commit.
    let prev = state.id;
    state = state.successor();
    state.lsn = 20;
    state.allocate(&catalog.metadata()?)?;
    catalog.commit(prev, &state, "append")?;
    assert_eq!(catalog.load()?.unwrap().lsn, 20);

    // Authorized Managed("postberg") drop_table_with_origin succeeds.
    catalog
        .inner()
        .drop_table_with_origin(&ident, false, &WriteOrigin::managed(MANAGED_BY_POSTBERG))
        .unwrap();
    assert!(!catalog.inner().table_exists(&ident).unwrap());
    Ok(())
}

#[test]
fn unmanaged_tables_get_postberg_stamp_in_commit_and_expire_requests() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let catalog = open_local_s3_cas(dir.path(), "public", "legacy")?;
    let mut state = initial_state(3);
    let unmanaged = raw_table_metadata(catalog.table_location(), &state, None);
    let stamp = json!({
        "action": "set-properties",
        "updates": { MANAGED_BY_PROPERTY: MANAGED_BY_POSTBERG },
    });

    state = state.successor();
    state.lsn = 10;
    state.allocate(&unmanaged)?;
    let request = commit_request(catalog.store().as_ref(), &unmanaged, 0, &state, "append")?;
    assert_eq!(
        request["updates"].as_array().unwrap().last(),
        Some(&stamp),
        "unmanaged commit must stage a goose.managed_by stamp"
    );

    // Already-owned tables are not stamped again.
    let owned = raw_table_metadata(catalog.table_location(), &state, Some(MANAGED_BY_POSTBERG));
    let mut owned_state = initial_state(3).successor();
    owned_state.lsn = 20;
    owned_state.allocate(&owned)?;
    let owned_request =
        commit_request(catalog.store().as_ref(), &owned, 0, &owned_state, "append")?;
    assert!(
        !owned_request["updates"]
            .as_array()
            .unwrap()
            .contains(&stamp)
    );

    // Snapshot expiration on an unmanaged table stamps it too.
    let expired = expire_snapshots_request(&unmanaged, &[7])?;
    assert_eq!(expired["updates"].as_array().unwrap().last(), Some(&stamp));
    Ok(())
}

#[test]
fn local_fs_upgrade_commit_applies_postberg_stamp_update() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let catalog = LocalFsCatalog::new(dir.path())?;
    let mut state = initial_state(3);
    let location = catalog.store().root().to_owned();
    let meta = raw_table_metadata(&location, &state, None);
    let metadata_dir = dir.path().join("metadata");
    std::fs::write(metadata_dir.join("version-hint.text"), "1")?;
    std::fs::write(
        metadata_dir.join("v1.metadata.json"),
        serde_json::to_vec(&meta)?,
    )?;

    catalog.prepare(&state)?;
    state = state.successor();
    state.lsn = 30;
    state.allocate(&meta)?;
    catalog.commit(0, &state, "append")?;

    let after = catalog.metadata()?;
    assert_eq!(
        after["properties"][MANAGED_BY_PROPERTY],
        MANAGED_BY_POSTBERG
    );
    assert_eq!(after["snapshots"].as_array().unwrap().len(), 1);
    Ok(())
}
