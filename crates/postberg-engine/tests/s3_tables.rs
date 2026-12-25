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

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

type Result<T = ()> = std::result::Result<T, exn::Exn>;
use postberg_engine::Coordinator;
use postberg_engine::Crash;
use postberg_iceberg::AwsCredentials;
use postberg_iceberg::IcebergCatalog;
use postberg_iceberg::S3TablesCatalog;
use postberg_iceberg::S3TablesConfig;
use postberg_index::InMemoryPkIndex;
use postberg_pg::Column;
use postberg_pg::PgValue as V;
use postberg_pg::Relation;
use serde_json::Value;
use serde_json::json;
use tiny_http::Request;
use tiny_http::Response;
use tiny_http::Server;

const ARN: &str = "arn:aws:s3tables:us-west-2:123456789012:bucket/test";
const LOCATION: &str = "s3://managed/assigned";
const ROOT: &str = "/iceberg/v1/catalog%2Fprefix/namespaces";

fn header<'a>(req: &'a Request, name: &'static str) -> &'a str {
    req.headers()
        .iter()
        .find(|h| h.field.equiv(name))
        .unwrap_or_else(|| panic!("missing {name}"))
        .value
        .as_str()
}

#[derive(Default)]
struct Mock {
    delete_reads: Arc<std::sync::atomic::AtomicUsize>,
    endpoint: String,
    service: &'static str,
    version: u8,
    namespace: bool,
    meta: Value,
    objects: HashMap<String, Vec<u8>>,
    loads: usize,
    rejected: Option<(String, Vec<u8>)>,
    retried: bool,
    ranged: bool,
    async_load: bool,
}

impl Mock {
    fn vend(&self, key: &str) -> Value {
        json!({"metadata":self.meta,"config":{
            "s3.access-key-id": key,
            "s3.secret-access-key":"scoped-secret",
            "s3.session-token":format!("{key}-token"),
            "s3.region":"eu-west-2",
            "s3.endpoint":self.endpoint,
            "expiration-time":if key=="expired" {"1"} else {"4102444800000"},
        }})
    }

    fn catalog(&mut self, req: &Request, body: Vec<u8>) -> (u16, Value) {
        let path = req.url();
        let auth = header(req, "authorization");
        assert!(
            auth.contains("Credential=caller/")
                && auth.contains(&format!("/us-west-2/{}/aws4_request", self.service))
        );
        assert_eq!(header(req, "x-amz-security-token"), "caller-token");
        let data: Value = if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&body).unwrap()
        };
        let ns = format!("{ROOT}/demo");
        let tables = format!("{ns}/tables");
        let table = format!("{tables}/events");
        match req.method().as_str() {
            "GET" if path.starts_with("/iceberg/v1/config") => {
                let warehouse = if self.service == "glue" {
                    "123456789012%3As3tablescatalog%2Ftest"
                } else {
                    "arn%3Aaws%3As3tables%3Aus-west-2%3A123456789012%3Abucket%2Ftest"
                };
                assert_eq!(path, format!("/iceberg/v1/config?warehouse={warehouse}"));
                (
                    200,
                    json!({"defaults":{"prefix":"wrong"},"overrides":{"prefix":"catalog%2Fprefix"}}),
                )
            }
            "GET" if path == ns => (if self.namespace { 200 } else { 404 }, json!({})),
            "POST" if path == ROOT => {
                assert_eq!(data["namespace"], json!(["demo"]));
                assert!(!self.namespace);
                self.namespace = true;
                (if self.version == 3 { 409 } else { 200 }, json!({}))
            }
            "GET" if path == table => {
                assert_eq!(
                    header(req, "X-Iceberg-Access-Delegation"),
                    "vended-credentials"
                );
                assert!(self.namespace);
                if std::mem::take(&mut self.async_load) {
                    return (202, self.vend("fresh"));
                }
                if self.meta.is_null() {
                    return (404, json!({}));
                }
                self.loads += 1;
                let key = if self.rejected.is_some() || self.retried {
                    "fresh"
                } else if self.loads == 1 {
                    "expired"
                } else {
                    "denied"
                };
                if self.meta["snapshots"].as_array().unwrap().is_empty() {
                    self.meta["current-snapshot-id"] = if self.loads == 1 {
                        Value::Null
                    } else {
                        json!(-1)
                    };
                }
                (200, self.vend(key))
            }
            "POST" if path == tables => {
                assert_eq!(
                    header(req, "X-Iceberg-Access-Delegation"),
                    "vended-credentials"
                );
                assert!(self.namespace && self.meta.is_null() && self.objects.is_empty());
                assert!(data.get("location").is_none());
                assert_eq!(data["name"], "events");
                assert_eq!(data["schema"]["fields"][0]["name"], "id");
                assert_eq!(
                    data["properties"]["format-version"],
                    self.version.to_string()
                );
                assert_eq!(
                    data["properties"][postberg_iceberg::MANAGED_BY_PROPERTY],
                    postberg_iceberg::MANAGED_BY_POSTBERG
                );
                self.meta = json!({"table-uuid":"uuid","location":LOCATION,"format-version":self.version,
                    "last-updated-ms":1,"last-sequence-number":0,"last-column-id":2,"last-partition-id":999,
                    "default-spec-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],"default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}],"next-row-id":0,"schemas":[data["schema"]],"current-schema-id":0,"snapshots":[]});
                (200, self.vend("expired"))
            }
            "POST" if path == table => {
                let expected = self.meta["current-snapshot-id"]
                    .as_u64()
                    .filter(|id| *id != 0);
                assert_eq!(data["requirements"][0]["uuid"], "uuid");
                assert_eq!(data["requirements"][1]["snapshot-id"], json!(expected));
                let snap = &data["updates"][0]["snapshot"];
                assert_eq!(data["updates"][1]["snapshot-id"], snap["snapshot-id"]);
                assert_eq!(snap["parent-snapshot-id"], json!(expected));
                for path in [&snap["summary"]["postberg.state"], &snap["manifest-list"]] {
                    let path = path.as_str().unwrap();
                    assert!(path.starts_with(&format!("{LOCATION}/metadata/")));
                    assert!(self.objects.contains_key(&path[4..]));
                }
                self.meta["last-sequence-number"] = snap["sequence-number"].clone();
                if self.version == 3 {
                    self.meta["next-row-id"] = json!(
                        snap["first-row-id"].as_u64().unwrap()
                            + snap["added-rows"].as_u64().unwrap()
                    );
                }
                self.meta["current-snapshot-id"] = snap["snapshot-id"].clone();
                self.meta["snapshots"]
                    .as_array_mut()
                    .unwrap()
                    .push(snap.clone());
                (
                    200,
                    json!({"metadata-location":"s3://managed/metadata.json","metadata":self.meta}),
                )
            }
            _ => panic!("unexpected REST request {req:?}"),
        }
    }

    fn object(&mut self, req: &Request, body: Vec<u8>) -> (u16, Vec<u8>) {
        assert!(!self.meta.is_null() && req.url().starts_with("/managed/assigned/"));
        let auth = header(req, "authorization");
        assert!(auth.contains("/eu-west-2/s3/aws4_request"));
        if !self.retried && self.rejected.is_none() {
            // The expired session must have been renewed before the first PUT.
            assert!(self.loads >= 2);
            assert!(auth.contains("Credential=denied/"));
            assert_eq!(header(req, "x-amz-security-token"), "denied-token");
            assert_eq!(req.method().as_str(), "PUT");
            self.rejected = Some((req.url().into(), body));
            return (403, vec![]);
        }
        assert!(auth.contains("Credential=fresh/"));
        assert_eq!(header(req, "x-amz-security-token"), "fresh-token");
        if let Some((url, bytes)) = self.rejected.take() {
            assert_eq!(url, req.url());
            assert_eq!(bytes, body);
            self.retried = true;
        }
        if req.method().as_str() == "PUT" {
            self.objects.insert(req.url().into(), body);
            return (200, vec![]);
        }
        assert_eq!(req.method().as_str(), "GET");
        if req.url().contains("dv-") {
            self.delete_reads
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        let bytes = &self.objects[req.url()];
        if req.headers().iter().any(|h| h.field.equiv("range")) {
            let (start, end) = header(req, "range")
                .strip_prefix("bytes=")
                .unwrap()
                .split_once('-')
                .unwrap();
            self.ranged = true;
            return (
                206,
                bytes[start.parse::<usize>().unwrap()..=end.parse::<usize>().unwrap()].to_vec(),
            );
        }
        (200, bytes.clone())
    }

    fn handle(&mut self, mut req: Request) {
        let mut body = Vec::new();
        req.as_reader().read_to_end(&mut body).unwrap();
        assert_eq!(header(&req, "x-amz-content-sha256").len(), 64);
        let (status, data) = if req.url().starts_with("/iceberg/") {
            let (status, result) = self.catalog(&req, body);
            (status, serde_json::to_vec(&result).unwrap())
        } else {
            self.object(&req, body)
        };
        let mut response = Response::from_data(data).with_status_code(status);
        if status == 206 {
            let interval = header(&req, "range").strip_prefix("bytes=").unwrap();
            response.add_header(
                tiny_http::Header::from_bytes(
                    "Content-Range",
                    format!("bytes {interval}/{}", self.objects[req.url()].len()),
                )
                .unwrap(),
            );
        }
        req.respond(response).unwrap();
    }
}

fn lifecycle(version: u8, service: &'static str) -> Result<()> {
    let server = Server::http("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", server.server_addr());
    let config = S3TablesConfig {
        table_bucket_arn: ARN.into(),
        namespace: "demo".into(),
        table: "events".into(),
        region: None,
        endpoint: Some(format!("{endpoint}/iceberg")),
        signing_service: Some(service.into()),
        aws_profile: None,
        iceberg_version: Some(version),
    };
    let (stop, rx) = mpsc::channel::<()>();
    let reads = Arc::new(std::sync::atomic::AtomicUsize::default());
    let delete_reads = reads.clone();
    let worker = thread::spawn(move || {
        let mut mock = Mock {
            delete_reads,
            async_load: true,
            endpoint,
            version,
            service,
            ..Mock::default()
        };
        while matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty)) {
            if let Some(req) = server.recv_timeout(Duration::from_millis(10)).unwrap() {
                mock.handle(req)
            }
        }
        mock
    });
    let catalog = || -> Result<Arc<S3TablesCatalog>> {
        Ok(Arc::new(
            S3TablesCatalog::with_credentials(
                &config,
                Some(AwsCredentials {
                    access_key_id: "caller".into(),
                    secret_access_key: "secret".into(),
                    session_token: Some("caller-token".into()),
                    expiration_ms: None,
                }),
            )?
            .governed(
                postberg_iceberg::Retention::postberg(
                    postberg_iceberg::Exclusion::InceptionExclusion,
                    false,
                ),
                false,
            ),
        ))
    };
    let relation = Relation {
        id: 42,
        namespace: "public".into(),
        name: "events".into(),
        identity: b'd',
        columns: vec![
            Column {
                id: 1,
                name: "id".into(),
                oid: 20,
                typmod: -1,
                key: true,
                attnum: 0,
                initial_default: None,
            },
            Column {
                id: 2,
                name: "value".into(),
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
    let index = Arc::new(InMemoryPkIndex::default());
    let open = |source| -> Result<Coordinator> {
        Ok(Coordinator::open(
            catalog()?,
            index.clone(),
            source,
            "slot",
            version,
        )?)
    };
    let error = catalog()?.metadata().unwrap_err();
    assert!(error.to_string().contains("202"));
    assert!(catalog()?.load()?.is_none());
    let mut c = open(Some(relation.clone()))?;
    if version == 3 {
        // Interrupted after create, before the first snapshot.
        drop(c);
        c = open(Some(relation))?;
    }
    let row = |id, value: &str| vec![V::I64(id), V::Text(value.into())];
    c.insert(row(1, "old"))?;
    c.insert(row(2, "delete"))?;
    if version == 2 {
        c.insert(row(4, "untouched"))?;
    }
    c.flush(10, Crash::None)?;
    c.update(row(1, "new"), None, false)?;
    c.insert(row(3, "also deleted"))?;
    c.flush(20, Crash::None)?;
    c.delete(&row(2, "delete"))?;
    c.delete(&row(3, "also deleted"))?;
    c.flush(30, Crash::None)?;
    if version == 2 {
        reads.store(0, std::sync::atomic::Ordering::SeqCst);
        for id in [4, 1] {
            c.update(vec![V::I64(id), V::Unchanged], None, false)?;
        }
        assert_eq!(reads.swap(0, std::sync::atomic::Ordering::SeqCst), 1);
        c.delete(&row(4, "untouched"))?;
    }
    assert_eq!(c.live()?.len(), if version == 2 { 2 } else { 1 });
    if version == 2 {
        assert_eq!(
            c.state().files[&1].delete.as_ref().unwrap().path,
            c.state().files[&2].delete.as_ref().unwrap().path
        );
        reads.store(0, std::sync::atomic::Ordering::SeqCst);
        Coordinator::open(
            catalog()?,
            Arc::new(InMemoryPkIndex::default()),
            None,
            "slot",
            version,
        )?;
        assert_eq!(reads.swap(0, std::sync::atomic::Ordering::SeqCst), 1);
    }
    let ready = c.plan()?.execute()?;
    if version == 2 {
        assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    }
    c.finish(ready, Crash::None)?;
    c.update(vec![V::I64(1), V::Unchanged], None, false)?;
    let err = c.flush(40, Crash::AfterCatalog).unwrap_err();
    assert!(err.to_string().contains("injected crash after catalog"));
    assert_eq!(c.acknowledged(), 30);
    drop(c);
    let recovered = open(None)?;
    assert_eq!(recovered.acknowledged(), 40);
    assert_eq!(
        recovered.live()?.into_values().collect::<Vec<_>>(),
        [row(1, "new")]
    );
    drop(stop);
    let mock = worker.join().unwrap();
    assert!(mock.ranged && mock.retried);
    assert_eq!(mock.meta["snapshots"].as_array().unwrap().len(), 5);
    assert!(
        mock.objects.keys().any(|k| k.contains("/dv-")
            && k.ends_with(if version == 3 { ".puffin" } else { ".parquet" }))
    );
    Ok(())
}

#[test]
fn s3_tables_v2() -> Result<()> {
    lifecycle(2, "s3tables")
}

#[test]
fn glue_v3_interrupted_bootstrap() -> Result<()> {
    lifecycle(3, "glue")
}

#[test]
fn s3_list_cycle_and_conditional_conflicts() -> Result<()> {
    use postberg_iceberg::PreconditionConflict;
    use postberg_iceberg::S3Session;
    use postberg_iceberg::S3Store;
    use postberg_iceberg::Store;
    let server = Server::http("127.0.0.1:0").unwrap();
    let session = S3Session {
        endpoint: Some(format!("http://{}", server.server_addr())),
        region: "us-east-1".into(),
        credentials: AwsCredentials {
            access_key_id: "test".into(),
            secret_access_key: "local".into(),
            session_token: None,
            expiration_ms: None,
        },
    };
    let store = S3Store::with_refresh("s3://bucket/test", session, || {
        exn::bail!(postberg_iceberg::IcebergError::new("unexpected refresh"))
    })?;
    let worker = thread::spawn(move || {
        let next = || {
            server
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .expect("expected S3 request")
        };
        for (range, data) in [
            ("bytes 1-4/10", "abcd"),
            ("bytes 0-3/11", "abcd"),
            ("", "abcd"),
            ("bytes 0-3/10", "abcde"),
            ("bytes 0-3/10", "abcd"),
        ] {
            let req = next();
            assert_eq!(header(&req, "range"), "bytes=0-3");
            let mut response = Response::from_string(data).with_status_code(206);
            if !range.is_empty() {
                response.add_header(tiny_http::Header::from_bytes("Content-Range", range).unwrap());
            }
            req.respond(response).unwrap();
        }
        next()
            .respond(
                Response::from_data(vec![0; 8192])
                    .with_header(tiny_http::Header::from_bytes("ETag", "\"root\"").unwrap()),
            )
            .unwrap();
        for token in ["", "a", "b", "a"] {
            let req = next();
            assert!(req.url().contains("encoding-type=url"));
            req.respond(Response::from_string(format!("<ListBucketResult><EncodingType>url</EncodingType><Contents><Key>test%2Fa%01%2520</Key></Contents><IsTruncated>{}</IsTruncated><NextContinuationToken>{token}</NextContinuationToken></ListBucketResult>",!token.is_empty()))).unwrap();
        }
        let req = next();
        assert_eq!(header(&req, "range"), "bytes=0-3");
        req.respond(Response::empty(412)).unwrap();
        let req = next();
        assert_eq!(header(&req, "if-match"), "\"strong\"");
        req.respond(Response::empty(409)).unwrap();
        let req = next();
        assert_eq!(header(&req, "if-none-match"), "*");
        req.respond(Response::empty(412)).unwrap();
        for status in [202, 202, 201, 206, 200, 202] {
            next()
                .respond(
                    Response::empty(status)
                        .with_header(tiny_http::Header::from_bytes("ETag", "\"strong\"").unwrap()),
                )
                .unwrap();
        }
    });
    let path = "s3://bucket/test/a";
    for _ in 0..4 {
        assert!(store.range(path, 0, 4, 10).is_err());
    }
    assert_eq!(&store.range(path, 0, 4, 10)?[..], b"abcd");
    assert!(
        store
            .get_with_etag(path, 4095)
            .unwrap_err()
            .to_string()
            .contains("read limit")
    );
    assert_eq!(store.list_prefix(path)?, ["s3://bucket/test/a\x01%20"]);
    assert!(
        store
            .list_prefix(path)
            .unwrap_err()
            .to_string()
            .contains("stalled")
    );
    assert!(
        postberg_iceberg::find_error::<PreconditionConflict>(
            &store.range(path, 0, 4, 10).unwrap_err()
        )
        .is_none()
    );
    assert!(store.put_if_match(path, vec![], "W/\"weak\"").is_err());
    assert!(
        postberg_iceberg::find_error::<PreconditionConflict>(
            &store.put_if_match(path, vec![], "\"strong\"").unwrap_err()
        )
        .is_some()
    );
    assert!(
        postberg_iceberg::find_error::<PreconditionConflict>(
            &store.put_if_none_match(path, vec![]).unwrap_err()
        )
        .is_some()
    );
    assert!(store.put(path, vec![]).is_err());
    assert!(store.put_if_none_match(path, vec![]).is_err());
    assert!(store.put_if_match(path, vec![], "\"strong\"").is_err());
    assert!(store.get(path).is_err());
    assert!(store.range(path, 0, 4, 10).is_err());
    assert!(store.delete(path).is_err());
    worker.join().unwrap();
    Ok(())
}

#[test]
fn expired_intent_verification_bypasses_s3_puffin_cache() -> Result<()> {
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use postberg_engine::checkpoint::Binding;
    use postberg_engine::checkpoint::Checkpoint;
    use postberg_engine::checkpoint::SlotIncarnation;
    use postberg_engine::checkpoint::SourceRelationIncarnation;
    use postberg_iceberg::MemoryStore;
    use postberg_iceberg::Retention;

    let server = Server::http("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", server.server_addr());
    let objects = Arc::new(Mutex::new(HashMap::<String, Vec<u8>>::new()));
    let fail_commit = Arc::new(AtomicBool::new(false));
    let puffin_gets = Arc::new(AtomicUsize::new(0));
    let (stop_tx, stop_rx) = mpsc::channel();
    let objects_srv = objects.clone();
    let fail_srv = fail_commit.clone();
    let puffin_gets_srv = puffin_gets.clone();
    let ep_srv = endpoint.clone();
    let worker = thread::spawn(move || {
        let mut namespace = false;
        let mut meta = Value::Null;
        while matches!(stop_rx.try_recv(), Err(mpsc::TryRecvError::Empty)) {
            let Some(mut req) = server.recv_timeout(Duration::from_millis(20)).unwrap() else {
                continue;
            };
            let mut body = Vec::new();
            req.as_reader().read_to_end(&mut body).unwrap();
            let url = req.url().to_owned();
            let method = req.method().as_str().to_owned();
            let (status, payload) = if url.starts_with("/iceberg/") {
                let data: Value = if body.is_empty() {
                    Value::Null
                } else {
                    serde_json::from_slice(&body).unwrap()
                };
                let ns = format!("{ROOT}/demo");
                let tables = format!("{ns}/tables");
                let table = format!("{tables}/events");
                let vend = |m: &Value| {
                    json!({
                        "metadata": m,
                        "config": {
                            "s3.access-key-id": "fresh",
                            "s3.secret-access-key": "scoped-secret",
                            "s3.session-token": "fresh-token",
                            "s3.region": "eu-west-2",
                            "s3.endpoint": ep_srv,
                            "expiration-time": "4102444800000",
                        }
                    })
                };
                let (code, val) = match method.as_str() {
                    "GET" if url.starts_with("/iceberg/v1/config") => (
                        200,
                        json!({"defaults": {}, "overrides": {"prefix": "catalog%2Fprefix"}}),
                    ),
                    "GET" if url == ns => (if namespace { 200 } else { 404 }, json!({})),
                    "POST" if url == ROOT => {
                        namespace = true;
                        (200, json!({}))
                    }
                    "GET" if url == table => {
                        if meta.is_null() {
                            (404, json!({}))
                        } else {
                            (200, vend(&meta))
                        }
                    }
                    "POST" if url == tables => {
                        meta = json!({
                            "table-uuid": "uuid",
                            "location": LOCATION,
                            "format-version": 3,
                            "last-updated-ms": 1,
                            "last-sequence-number": 0,
                            "last-column-id": 2,
                            "last-partition-id": 999,
                            "default-spec-id": 0,
                            "partition-specs": [{"spec-id": 0, "fields": []}],
                            "default-sort-order-id": 0,
                            "sort-orders": [{"order-id": 0, "fields": []}],
                            "next-row-id": 0,
                            "schemas": [data["schema"]],
                            "current-schema-id": 0,
                            "snapshots": []
                        });
                        (200, vend(&meta))
                    }
                    "POST" if url == table => {
                        if fail_srv.load(Ordering::SeqCst) {
                            (500, json!({"error": {"message": "gateway timeout"}}))
                        } else {
                            let snap = &data["updates"][0]["snapshot"];
                            meta["last-sequence-number"] = snap["sequence-number"].clone();
                            meta["next-row-id"] = json!(
                                snap["first-row-id"].as_u64().unwrap()
                                    + snap["added-rows"].as_u64().unwrap()
                            );
                            meta["current-snapshot-id"] = snap["snapshot-id"].clone();
                            meta["refs"] = json!({
                                "main": {
                                    "snapshot-id": snap["snapshot-id"],
                                    "type": "branch"
                                }
                            });
                            meta["snapshots"].as_array_mut().unwrap().push(snap.clone());
                            (
                                200,
                                json!({"metadata-location": "s3://managed/metadata.json", "metadata": meta}),
                            )
                        }
                    }
                    _ => panic!("unexpected REST request {method} {url}"),
                };
                (code, serde_json::to_vec(&val).unwrap())
            } else {
                let mut objs = objects_srv.lock().unwrap();
                match method.as_str() {
                    "PUT" => {
                        objs.insert(url.clone(), body);
                        (200, vec![])
                    }
                    "GET" => {
                        if url.ends_with(".puffin") {
                            puffin_gets_srv.fetch_add(1, Ordering::SeqCst);
                        }
                        match objs.get(&url) {
                            Some(b) => (200, b.clone()),
                            None => (404, vec![]),
                        }
                    }
                    "DELETE" => {
                        objs.remove(&url);
                        (204, vec![])
                    }
                    _ => panic!("unexpected S3 request {method} {url}"),
                }
            };
            req.respond(Response::from_data(payload).with_status_code(status))
                .unwrap();
        }
    });

    let cfg = S3TablesConfig {
        table_bucket_arn: ARN.into(),
        namespace: "demo".into(),
        table: "events".into(),
        endpoint: Some(format!("{endpoint}/iceberg")),
        region: Some("us-west-2".into()),
        signing_service: Some("s3tables".into()),
        aws_profile: None,
        iceberg_version: Some(3),
    };
    let retention = Retention::Catalog {
        max_snapshot_age_hours: 2,
        min_snapshots_to_keep: 3,
        min_commit_interval_ms: 1000,
        consumer_lifetime_ms: 1000,
        stage_to_outcome_ms: 500,
        post_to_outcome_ms: 100,
        orphan_window_ms: 600,
    };
    let cat = Arc::new(
        S3TablesCatalog::with_credentials(
            &cfg,
            Some(AwsCredentials {
                access_key_id: "caller".into(),
                secret_access_key: "caller-secret".into(),
                session_token: Some("caller-token".into()),
                expiration_ms: None,
            }),
        )?
        .governed(retention, false),
    );
    let rel = Relation {
        id: 7,
        namespace: "public".into(),
        name: "events".into(),
        identity: b'd',
        columns: vec![
            Column {
                id: 1,
                name: "id".into(),
                oid: 25,
                typmod: -1,
                key: true,
                attnum: 0,
                initial_default: None,
            },
            Column {
                id: 2,
                name: "body".into(),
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
    let slot = SlotIncarnation {
        slot_name: "slot".into(),
        creation_consistent_point_lsn: 10,
        created_at: 42,
        source_system_id: "pg".into(),
        database_oid: 2,
        plugin: "pgoutput".into(),
        publication_name: "pub".into(),
        publication_epoch: 1,
        timeline_id: 1,
        timeline_divergence_lsn: None,
        attributes: Default::default(),
        tables: [("events".into(), 7)].into(),
    };
    let protected = Arc::new(MemoryStore::default());
    let cp = Checkpoint::acquire_after_drain(protected.clone(), &slot, 1)?;
    let bind = Binding {
        source_relation_incarnation: SourceRelationIncarnation {
            source_system_id: "pg".into(),
            database_oid: 2,
            table_oid: 7,
            topology_generation: 1,
        },
        membership_epoch: 1,
        destination_catalog_id: "rest".into(),
        table_uuid: "uuid".into(),
        target_ref: "main".into(),
        destination_generation: 1,
        activation_id: "initial".into(),
    };
    let mut c = Coordinator::open_managed(
        cat.clone(),
        Arc::new(InMemoryPkIndex::default()),
        Some(rel.clone()),
        "slot",
        3,
        cp.clone(),
        bind.clone(),
    )?;
    c.insert(vec![V::Text("a".into()), V::Text("v1".into())])?;
    c.insert(vec![V::Text("b".into()), V::Text("v2".into())])?;
    c.flush(10, Crash::None)?;

    // Upload a v3 Puffin DV (which populates the process-local S3 cache)
    // and fail the catalog POST so the intent stays pending past expiration.
    fail_commit.store(true, Ordering::SeqCst);
    c.delete(&vec![V::Text("a".into()), V::Text("v1".into())])?;
    assert!(c.flush(20, Crash::None).is_err());

    let pending = cp.pending(&bind)?.expect("pending intent");
    let puffin_uri = pending
        .staged_object_uris
        .iter()
        .find(|u| u.ends_with(".puffin"))
        .expect("staged Puffin DV")
        .clone();
    drop(c);
    drop(cp);

    thread::sleep(Duration::from_millis(620));

    // Orphan removal deletes ONLY the Puffin object from authoritative S3,
    // leaving manifests/data intact and leaving the process-local S3 cache hot.
    let puffin_key = puffin_uri.strip_prefix("s3:/").unwrap().to_owned();
    assert!(objects.lock().unwrap().remove(&puffin_key).is_some());
    puffin_gets.store(0, Ordering::SeqCst);
    assert!(cat.store().get_bounded(&puffin_uri, 256 << 20).is_ok());
    assert_eq!(
        puffin_gets.load(Ordering::SeqCst),
        0,
        "pre-recovery get_bounded must be served from hot local Puffin cache"
    );

    // Delayed gateway delivers the expired commit request after orphan removal.
    fail_commit.store(false, Ordering::SeqCst);
    cat.submit(&pending.exact_replayable_commit_request)?;

    // Recovery on the SAME catalog (with the hot local Puffin cache) must
    // bypass the cache, issue an authoritative S3 GET, detect the missing
    // Puffin object, refuse install, and evict the stale cache entry.
    let cp2 = Checkpoint::acquire_after_drain(protected, &slot, 2)?;
    assert!(
        Coordinator::open_managed(
            cat.clone(),
            Arc::new(InMemoryPkIndex::default()),
            Some(rel),
            "slot",
            3,
            cp2.clone(),
            bind,
        )
        .is_err()
    );
    assert!(cp2.lease_pinned(&pending.intent_id));
    assert!(
        puffin_gets.load(Ordering::SeqCst) >= 1,
        "recovery must issue an authoritative S3 GET for staged Puffin object"
    );
    assert!(
        cat.store().get_bounded(&puffin_uri, 256 << 20).is_err(),
        "authoritative 404 during recovery must evict stale local Puffin cache entry"
    );

    let _ = stop_tx.send(());
    worker.join().unwrap();
    Ok(())
}
