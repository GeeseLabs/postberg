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
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use goose_iceberg_catalog::Catalog as _;
use goose_iceberg_catalog::CatalogError;
use goose_iceberg_catalog::MANAGED_BY_GOOSEFLOW;
use goose_iceberg_catalog::MANAGED_BY_POSTBERG;
use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_iceberg_catalog::ObjectIO as _;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_iceberg_spec::IcebergType;
use postberg_iceberg::CatalogRejection;
use postberg_iceberg::DataFile;
use postberg_iceberg::ETag;
use postberg_iceberg::IcebergCatalog;
use postberg_iceberg::LocalFsCatalog;
use postberg_iceberg::LocalStore;
use postberg_iceberg::MemoryStore;
use postberg_iceberg::PreconditionConflict;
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

struct CountingStore {
    inner: Arc<dyn Store>,
    get_with_etag_paths: Mutex<Vec<String>>,
    get_uncached_paths: Mutex<Vec<String>>,
    delete_paths: Mutex<Vec<String>>,
    fail_next_if_match: AtomicBool,
    rendezvous: Option<(usize, Mutex<usize>, Condvar)>,
    active_gets: AtomicUsize,
    peak_active_gets: AtomicUsize,
}

impl CountingStore {
    fn new(inner: Arc<dyn Store>) -> Self {
        Self {
            inner,
            get_with_etag_paths: Mutex::new(Vec::new()),
            get_uncached_paths: Mutex::new(Vec::new()),
            delete_paths: Mutex::new(Vec::new()),
            fail_next_if_match: AtomicBool::new(false),
            rendezvous: None,
            active_gets: AtomicUsize::new(0),
            peak_active_gets: AtomicUsize::new(0),
        }
    }

    fn with_rendezvous(mut self, target: usize) -> Self {
        self.rendezvous = Some((target, Mutex::new(0), Condvar::new()));
        self
    }

    fn clear_logs(&self) {
        self.get_with_etag_paths.lock().unwrap().clear();
        self.get_uncached_paths.lock().unwrap().clear();
        self.delete_paths.lock().unwrap().clear();
    }
}

impl Store for CountingStore {
    fn root(&self) -> &str {
        self.inner.root()
    }
    fn get(&self, path: &str) -> postberg_iceberg::Result<Bytes> {
        self.inner.get(path)
    }
    fn get_uncached(&self, path: &str, limit: usize) -> postberg_iceberg::Result<Bytes> {
        let cur = self.active_gets.fetch_add(1, Ordering::AcqRel) + 1;
        self.peak_active_gets.fetch_max(cur, Ordering::AcqRel);
        if let Some((target, count_mu, cv)) = &self.rendezvous {
            let mut arrived = count_mu.lock().unwrap();
            *arrived += 1;
            if *arrived >= *target {
                cv.notify_all();
            } else {
                let _ = cv
                    .wait_timeout_while(arrived, std::time::Duration::from_secs(2), |n| {
                        *n < *target
                    })
                    .unwrap();
            }
        }
        self.get_uncached_paths
            .lock()
            .unwrap()
            .push(path.to_owned());
        let res = self.inner.get_uncached(path, limit);
        self.active_gets.fetch_sub(1, Ordering::AcqRel);
        res
    }
    fn put(&self, path: &str, bytes: Vec<u8>) -> postberg_iceberg::Result<()> {
        self.inner.put(path, bytes)
    }
    fn get_with_etag(
        &self,
        path: &str,
        limit: usize,
    ) -> postberg_iceberg::Result<Option<(Bytes, ETag)>> {
        self.get_with_etag_paths
            .lock()
            .unwrap()
            .push(path.to_owned());
        self.inner.get_with_etag(path, limit)
    }
    fn put_if_match(&self, path: &str, b: Vec<u8>, etag: &str) -> postberg_iceberg::Result<ETag> {
        if self.fail_next_if_match.swap(false, Ordering::AcqRel) {
            return Err(exn::Exn::new(PreconditionConflict)
                .raise(postberg_iceberg::IcebergError::new("injected race")));
        }
        self.inner.put_if_match(path, b, etag)
    }
    fn put_if_none_match(&self, path: &str, b: Vec<u8>) -> postberg_iceberg::Result<ETag> {
        self.inner.put_if_none_match(path, b)
    }
    fn list_prefix(&self, prefix: &str) -> postberg_iceberg::Result<Vec<String>> {
        self.inner.list_prefix(prefix)
    }
    fn delete(&self, path: &str) -> postberg_iceberg::Result<()> {
        self.delete_paths.lock().unwrap().push(path.to_owned());
        self.inner.delete(path)
    }
    fn delete_if_match(&self, path: &str, etag: &str) -> postberg_iceberg::Result<()> {
        self.delete_paths.lock().unwrap().push(path.to_owned());
        self.inner.delete_if_match(path, etag)
    }
}

#[test]
fn s3_cas_commit_o1_s100_incremental_manifests_and_monotonic_drop_column_schema() -> TestResult<()>
{
    let dir = tempfile::tempdir()?;
    let raw_wh = Arc::new(LocalStore::new(dir.path())?);
    let warehouse = raw_wh.root().to_owned();
    let counting = Arc::new(CountingStore::new(raw_wh));
    let catalog = S3CasCatalog::from_stores(
        &warehouse,
        "public",
        "orders",
        counting.clone(),
        |table_location| {
            let path = table_location
                .strip_prefix("file://")
                .expect("file:// table location");
            Ok(Arc::new(LocalStore::new(std::path::Path::new(path))?))
        },
    )?;

    let mut state = initial_state(3);
    catalog.prepare(&state)?;

    // 1. S = 100 consecutive data commits routed through `commit_table_from_loaded`:
    //    - High-frequency flushes emit Added-only delta manifests (`existing_files_count == 0`)
    //      with periodic bounded tail consolidation (`TAIL_MANIFEST_LIMIT = 8`), so live manifest
    //      fan-out stays O(1).
    //    - Tier-2b validation reads ONLY `parent` + `child` manifests (never `S_1..S_{S-2}`),
    //      keeping `submit()` GET count strictly O(1) even at S = 100.
    let mut prev = 0u64;
    let mut snap_ids = Vec::new();
    let mut added_only_flushes = 0usize;
    let mut max_submit_uncached_gets = 0usize;
    let mut s100_uncached_gets = 0usize;
    for seq in 1..=100u64 {
        let meta = catalog.metadata()?;
        state = state.successor();
        state.lsn = seq * 100;
        let file_id = state.next_file;
        state.next_file += 1;
        state.files.insert(
            file_id,
            DataFile {
                path: format!("{}/data/part-{seq}.parquet", catalog.table_location()),
                count: 10,
                size: 64,
                first_row: None,
                snapshot: state.id,
                sequence: state.sequence,
                file_sequence_number: Some(state.sequence),
                lsn: state.lsn,
                delete: None,
            },
        );
        state.allocate(&meta)?;
        let req = commit_request(catalog.store().as_ref(), &meta, prev, &state, "append")?;
        let snap_val = req["updates"]
            .as_array()
            .unwrap()
            .iter()
            .find(|u| u["action"] == "add-snapshot")
            .unwrap()["snapshot"]
            .clone();
        let staged: Vec<String> = serde_json::from_str(
            snap_val["summary"]["postberg.staged-manifests"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(staged.len(), 1, "seq {seq} should stage 1 manifest shard");
        let list_bytes = catalog
            .store()
            .get(snap_val["manifest-list"].as_str().unwrap())?;
        let list_entries = goose_iceberg_spec::manifest::decode_list(
            &goose_iceberg_spec::Snapshot {
                snapshot_id: state.id as i64,
                parent_snapshot_id: (prev != 0).then_some(prev as i64),
                sequence_number: state.sequence,
                timestamp_ms: 0,
                manifest_list: snap_val["manifest-list"].as_str().unwrap().to_owned(),
                schema_id: Some(0),
                first_row_id: state.first_row,
                added_rows: Some(10),
                summary: Default::default(),
            },
            &list_bytes,
        )
        .unwrap();
        let new_header = list_entries
            .iter()
            .find(|m| m.manifest_path == staged[0])
            .expect("staged manifest header");
        if new_header.existing_files_count == 0 && new_header.deleted_files_count == 0 {
            added_only_flushes += 1;
        }
        if seq == 100 {
            assert_eq!(
                new_header.existing_files_count, 0,
                "S=100 flush must emit an Added-only delta manifest"
            );
            assert_eq!(new_header.added_files_count, 1);
        }

        counting.clear_logs();
        catalog.submit(&req)?;
        assert_eq!(
            counting.get_with_etag_paths.lock().unwrap().len(),
            1,
            "seq {seq} submit() must load the table pointer once via commit_table_from_loaded"
        );
        let uncached = counting.get_uncached_paths.lock().unwrap().clone();
        max_submit_uncached_gets = max_submit_uncached_gets.max(uncached.len());
        if seq == 100 {
            s100_uncached_gets = uncached.len();
        }
        prev = state.id;
        snap_ids.push(state.id);
    }
    assert!(
        added_only_flushes >= 85,
        "expected >= 85/100 flushes to emit Added-only manifests (existing_files_count == 0), got {added_only_flushes}"
    );
    assert!(
        max_submit_uncached_gets <= 14,
        "every commit in S=1..=100 must remain O(1) (<= 14 uncached GETs), got max={max_submit_uncached_gets}"
    );
    assert!(
        s100_uncached_gets <= 10,
        "S=100 incremental commit must stay O(1) (<= 10 uncached GETs, never O(S)), got {s100_uncached_gets}"
    );

    // 1b. Pure Puffin DV delete commit at S=101 hits Tier-2a (`O(ΔM)`): zero data manifest GETs!
    let meta = catalog.metadata()?;
    state = state.successor();
    state.lsn = 10_100;
    let target_path = state.files.get(&1).unwrap().path.clone();
    let dv_path = format!("{}/data/dv-101.puffin", catalog.table_location());
    let mut masks = std::collections::BTreeMap::new();
    masks.insert(target_path, [0u64].into_iter().collect());
    let puffin = postberg_iceberg::write_puffin(&masks)?;
    let blob = postberg_iceberg::puffin_blobs(&puffin)?.remove(0);
    catalog.store().put(&dv_path, puffin.clone())?;
    let prior_f1 = state.files.get(&1).unwrap().clone();
    state.removed = vec![prior_f1];
    state.files.get_mut(&1).unwrap().delete = Some(postberg_iceberg::DeleteFile {
        path: dv_path,
        size: puffin.len() as u64,
        offset: blob.offset,
        length: blob.length,
        count: 1,
        snapshot: state.id,
        sequence: state.sequence,
        file_sequence_number: Some(state.sequence),
    });
    state.allocate(&meta)?;
    let dv_req = commit_request(catalog.store().as_ref(), &meta, prev, &state, "overwrite")?;
    counting.clear_logs();
    catalog.submit(&dv_req)?;
    let dv_uncached = counting.get_uncached_paths.lock().unwrap().clone();
    assert!(
        dv_uncached.iter().all(|p| !p.contains("-data")),
        "Tier-2a pure delete commit at S=101 must not read data manifests, got: {dv_uncached:?}"
    );
    assert!(
        dv_uncached.len() <= 5,
        "Tier-2a pure delete commit must stay O(ΔM) (<= 5 uncached GETs), got {dv_uncached:?}"
    );
    state.removed.clear();
    prev = state.id;
    snap_ids.push(state.id);

    // 2. ADD COLUMN b (schema 1) -> DROP COLUMN b; ADD COLUMN c (schema 2) -> DROP COLUMN c must
    //    keep `schema-id` and `last-column-id` strictly monotonic (NEVER reusing schema 0 or
    //    regressing `last-column-id`, even if caller supplies a stale lower `last_column`).
    let schemas = [
        (
            1u32,
            3i32,
            1i64,
            3i64,
            json!({
                "type": "struct",
                "schema-id": 1,
                "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"},
                    {"id": 2, "name": "name", "required": false, "type": "string"},
                    {"id": 3, "name": "b", "required": false, "type": "string"}
                ],
                "identifier-field-ids": [1]
            }),
        ),
        (
            2u32,
            4i32,
            2i64,
            4i64,
            json!({
                "type": "struct",
                "schema-id": 2,
                "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"},
                    {"id": 2, "name": "name", "required": false, "type": "string"},
                    {"id": 4, "name": "c", "required": false, "type": "string"}
                ],
                "identifier-field-ids": [1]
            }),
        ),
        (
            3u32,
            2i32, // deliberately stale lower last_column: stage() must clamp monotonically to 4
            3i64, // must allocate strictly monotonic schema-id 3 (NOT reuse 0!)
            4i64,
            json!({
                "type": "struct",
                "schema-id": 0,
                "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"},
                    {"id": 2, "name": "name", "required": false, "type": "string"}
                ],
                "identifier-field-ids": [1]
            }),
        ),
    ];
    for (idx, (epoch, last_col, expected_schema_id, expected_last_col, schema)) in
        schemas.into_iter().enumerate()
    {
        let meta = catalog.metadata()?;
        state = state.successor();
        state.lsn = 20_000 + (idx as u64 + 1) * 100;
        state.epoch = epoch;
        state.last_column = last_col;
        state.schema = schema;
        let file_id = state.next_file;
        state.next_file += 1;
        state.files.insert(
            file_id,
            DataFile {
                path: format!("{}/data/ddl-{epoch}.parquet", catalog.table_location()),
                count: 5,
                size: 32,
                first_row: None,
                snapshot: state.id,
                sequence: state.sequence,
                file_sequence_number: Some(state.sequence),
                lsn: state.lsn,
                delete: None,
            },
        );
        state.allocate(&meta)?;
        catalog.commit(prev, &state, "append")?;
        let updated = catalog.metadata()?;
        assert_eq!(updated["current-schema-id"], expected_schema_id);
        assert_eq!(updated["last-column-id"], expected_last_col);
        state.last_column = expected_last_col as i32;
        prev = state.id;
        snap_ids.push(state.id);
    }

    // Subsequent non-DDL append after DROP COLUMN resumes Tier-2 O(1) commit validation.
    let meta = catalog.metadata()?;
    state = state.successor();
    state.lsn = 20_400;
    let file_id = state.next_file;
    state.next_file += 1;
    state.files.insert(
        file_id,
        DataFile {
            path: format!("{}/data/post-ddl.parquet", catalog.table_location()),
            count: 5,
            size: 32,
            first_row: None,
            snapshot: state.id,
            sequence: state.sequence,
            file_sequence_number: Some(state.sequence),
            lsn: state.lsn,
            delete: None,
        },
    );
    state.allocate(&meta)?;
    let post_ddl_req = commit_request(catalog.store().as_ref(), &meta, prev, &state, "append")?;
    counting.clear_logs();
    catalog.submit(&post_ddl_req)?;
    let post_ddl_gets = counting.get_uncached_paths.lock().unwrap().len();
    assert!(
        post_ddl_gets <= 14,
        "post-DDL commit must resume Tier-2 O(1) validation, got {post_ddl_gets} uncached GETs"
    );
    assert_eq!(catalog.metadata()?["current-schema-id"], 3);
    snap_ids.push(state.id);

    // 3. Expire older snapshots via commit_table_from_loaded: single pointer GET, zero manifest
    //    reads, and CAS precondition race maps to CatalogRejection with orphan cleanup.
    let meta = catalog.metadata()?;
    let expire_req = expire_snapshots_request(&meta, &snap_ids[..2])?;
    counting.clear_logs();
    catalog.submit(&expire_req)?;
    assert_eq!(
        counting.get_with_etag_paths.lock().unwrap().len(),
        1,
        "expire submit() must load the table pointer once via commit_table_from_loaded"
    );
    let uncached = counting.get_uncached_paths.lock().unwrap().clone();
    assert!(
        uncached.iter().all(|p| p.ends_with(".metadata.json")),
        "expire submit() must not read manifests, got: {uncached:?}"
    );

    let meta_before_race = catalog.metadata()?;
    let race_expire_req = expire_snapshots_request(&meta_before_race, &snap_ids[2..3])?;
    counting.clear_logs();
    counting.fail_next_if_match.store(true, Ordering::Release);
    let err = catalog.submit(&race_expire_req).unwrap_err();
    assert!(
        find_error::<CatalogRejection>(&err).is_some(),
        "expected CatalogRejection on commit_table_from_loaded CAS race, got: {err}"
    );
    let deleted = counting.delete_paths.lock().unwrap().clone();
    assert!(
        deleted.iter().any(|p| p.ends_with(".metadata.json")),
        "failed CAS race must clean up staged metadata, deletes: {deleted:?}"
    );
    Ok(())
}

#[test]
fn s3_cas_store_adapter_get_many_bounded_concurrency_and_delete_many() -> TestResult<()> {
    let mem = Arc::new(MemoryStore::new("memory://wh"));
    let counting = Arc::new(CountingStore::new(mem.clone()).with_rendezvous(2));

    let catalog = S3CasCatalog::from_stores(
        "memory://wh",
        "public",
        "batch_tbl",
        counting.clone(),
        |table_location| Ok(Arc::new(MemoryStore::new(table_location))),
    )?;
    let state = initial_state(3);
    catalog.prepare(&state)?;

    let loc = catalog.table_location().to_owned();
    let mut paths = Vec::new();
    for i in 0..8usize {
        let p = format!("{loc}/data/obj-{i}.bin");
        mem.put(&p, vec![i as u8; 4])?;
        paths.push(p);
    }

    let ident = TableIdent::new(Namespace::single("public").unwrap(), "batch_tbl").unwrap();
    let handle = catalog.inner().table_handle(ident.clone(), &loc).unwrap();

    // Empty batch performs zero reads.
    counting.clear_logs();
    assert!(handle.get_many(&[]).unwrap().is_empty());
    assert!(counting.get_uncached_paths.lock().unwrap().is_empty());

    // Batch with duplicates and reversed order preserves order, deduplicates, and runs
    // concurrently within bounded worker concurrency (verified deterministically via Condvar).
    let mut req: Vec<&str> = paths.iter().rev().map(String::as_str).collect();
    req.extend(paths.iter().map(String::as_str));
    let got = handle.get_many(&req).unwrap();
    let expected: Vec<Vec<u8>> = (0..8usize)
        .rev()
        .chain(0..8usize)
        .map(|i| vec![i as u8; 4])
        .collect();
    assert_eq!(got, expected);
    assert_eq!(
        counting.get_uncached_paths.lock().unwrap().len(),
        paths.len(),
        "get_many must deduplicate repeated paths"
    );
    let peak = counting.peak_active_gets.load(Ordering::Acquire);
    assert!(
        (2..=32).contains(&peak),
        "expected bounded concurrent fetches (2..=32), observed peak={peak}"
    );

    // Missing key fails closed.
    assert!(
        handle
            .get_many(&[paths[0].as_str(), &format!("{loc}/data/missing.bin")])
            .is_err()
    );

    // Purge drop exercises CasObjectStore::delete_many across all table objects.
    counting.clear_logs();
    catalog
        .inner()
        .drop_table_with_origin(&ident, true, &WriteOrigin::managed(MANAGED_BY_POSTBERG))
        .unwrap();
    assert!(
        mem.list_prefix(&format!("{loc}/"))?.is_empty(),
        "purge drop must remove all table objects"
    );
    assert!(counting.delete_paths.lock().unwrap().len() >= paths.len());
    Ok(())
}

#[test]
fn s3_cas_supports_nested_iceberg_types_struct_list_map() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let catalog = open_local_s3_cas(dir.path(), "public", "nested_events")?;

    let mut state = State {
        version: 3,
        slot: "postberg_slot".into(),
        schema: json!({
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"},
                {
                    "id": 2,
                    "name": "payload",
                    "required": false,
                    "type": {
                        "type": "struct",
                        "fields": [
                            {
                                "id": 3,
                                "name": "tags",
                                "required": false,
                                "type": {
                                    "type": "list",
                                    "element-id": 4,
                                    "element": "string",
                                    "element-required": false
                                }
                            },
                            {
                                "id": 5,
                                "name": "attrs",
                                "required": false,
                                "type": {
                                    "type": "map",
                                    "key-id": 6,
                                    "key": "string",
                                    "value-id": 7,
                                    "value": "long",
                                    "value-required": false
                                }
                            }
                        ]
                    }
                }
            ],
            "identifier-field-ids": [1]
        }),
        last_column: 7,
        ..Default::default()
    };

    catalog.prepare(&state)?;
    state = state.successor();
    state.lsn = 42;
    state.allocate(&catalog.metadata()?)?;
    catalog.commit(0, &state, "append")?;

    let reloaded = catalog.load()?.expect("reloaded nested state");
    assert_eq!(reloaded.lsn, 42);
    assert_eq!(reloaded.last_column, 7);

    let ident = TableIdent::new(Namespace::single("public").unwrap(), "nested_events").unwrap();
    let loaded = catalog.inner().load_table(&ident).unwrap();
    assert_eq!(loaded.metadata.fields().len(), 2);
    assert!(matches!(
        loaded.metadata.fields()[1].ty,
        IcebergType::Struct { ref fields }
            if matches!(fields[0].ty, IcebergType::List { element_id: 4, .. })
                && matches!(fields[1].ty, IcebergType::Map { key_id: 6, value_id: 7, .. })
    ));
    Ok(())
}
