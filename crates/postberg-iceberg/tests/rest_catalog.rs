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
use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;

use postberg_iceberg::AimdConfig;
use postberg_iceberg::AwsCredentials;
use postberg_iceberg::AwsOptions;
use postberg_iceberg::CatalogRejection;
use postberg_iceberg::IcebergCatalog;
use postberg_iceberg::RestAuth;
use postberg_iceberg::RestCatalog;
use postberg_iceberg::RestCatalogConfig;
use postberg_iceberg::Result;
use postberg_iceberg::S3AimdLimiter;
use postberg_iceberg::S3Session;
use postberg_iceberg::S3Store;
use postberg_iceberg::S3UrlStyle;
use postberg_iceberg::State;
use postberg_iceberg::Store;
use postberg_iceberg::find_error;
use serde_json::Value;
use serde_json::json;

struct HttpRequest {
    method: String,
    target: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

fn read_http_request(stream: &mut TcpStream) -> Option<HttpRequest> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut tmp).ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head = std::str::from_utf8(&buf[..header_end]).ok()?;
    let mut lines = head.split("\r\n");
    let first = lines.next()?;
    let mut parts = first.split_whitespace();
    let method = parts.next()?.to_owned();
    let target = parts.next()?.to_owned();
    let mut headers = BTreeMap::new();
    let mut content_len = 0usize;
    for line in lines {
        if line.is_empty() {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim().to_owned();
            if key == "content-length" {
                content_len = val.parse().unwrap_or(0);
            }
            headers.insert(key, val);
        }
    }
    let mut body = buf[header_end..].to_vec();
    while body.len() < content_len {
        let n = stream.read(&mut tmp).ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(content_len);
    Some(HttpRequest {
        method,
        target,
        headers,
        body,
    })
}

fn write_http_response(stream: &mut TcpStream, status: &str, body: &Value) {
    let payload = serde_json::to_vec(body).unwrap();
    let resp = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    let _ = stream.write_all(resp.as_bytes());
    let _ = stream.write_all(&payload);
    let _ = stream.flush();
}

struct MockRestServer {
    addr: String,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockRestServer {
    fn start(handler: impl Fn(HttpRequest) -> (&'static str, Value) + Send + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = stop.clone();
        let handle = thread::spawn(move || {
            while !stop_flag.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
                        if let Some(req) = read_http_request(&mut stream) {
                            let (status, body) = handler(req);
                            write_http_response(&mut stream, status, &body);
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::yield_now();
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            addr,
            stop,
            handle: Some(handle),
        }
    }
}

impl Drop for MockRestServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.addr.trim_start_matches("http://"));
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

#[test]
fn rest_catalog_from_config_discovers_prefix_creates_namespace_oauth2_refresh_and_commits()
-> Result<()> {
    let table_dir = tempfile::tempdir().unwrap();
    let canonical_dir = table_dir.path().canonicalize().unwrap();
    let table_location = format!("file://{}", canonical_dir.display());
    let table_location_srv = table_location.clone();

    let oauth_calls = Arc::new(AtomicUsize::new(0));
    let oauth_calls_srv = oauth_calls.clone();
    let forced_401_once = Arc::new(AtomicBool::new(false));
    let forced_401_srv = forced_401_once.clone();
    let namespace_created = Arc::new(AtomicBool::new(false));
    let namespace_created_srv = namespace_created.clone();
    let saw_delegation_header = Arc::new(AtomicBool::new(false));
    let saw_delegation_srv = saw_delegation_header.clone();
    let stored_metadata: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
    let stored_metadata_srv = stored_metadata.clone();

    let server = MockRestServer::start(move |req| {
        if req.method == "POST" && req.target == "/v1/oauth/tokens" {
            let form = String::from_utf8_lossy(&req.body);
            assert!(form.contains("grant_type=client_credentials"), "{form}");
            assert!(form.contains("client_id=postberg-client"), "{form}");
            assert!(form.contains("client_secret=super-secret"), "{form}");
            assert!(form.contains("scope=catalog"), "{form}");
            let n = oauth_calls_srv.fetch_add(1, Ordering::SeqCst) + 1;
            return (
                "200 OK",
                json!({
                    "access_token": format!("tok-{n}"),
                    "token_type": "bearer",
                    "expires_in": 3600
                }),
            );
        }

        let auth = req
            .headers
            .get("authorization")
            .cloned()
            .unwrap_or_default();
        let current_tok = format!("Bearer tok-{}", oauth_calls_srv.load(Ordering::SeqCst));
        if auth != current_tok {
            return (
                "401 Unauthorized",
                json!({"error":{"code":401,"message":"bad token","type":"NotAuthorizedException"}}),
            );
        }

        if req.method == "GET" && req.target == "/v1/config?warehouse=wh_prod" {
            return (
                "200 OK",
                json!({
                    "defaults": {},
                    "overrides": { "prefix": "catalog-a" }
                }),
            );
        }

        if req.method == "GET" && req.target == "/v1/catalog-a/namespaces/analytics%1Fsales" {
            if namespace_created_srv.load(Ordering::Acquire) {
                return ("200 OK", json!({"namespace": ["analytics", "sales"]}));
            }
            return (
                "404 Not Found",
                json!({"error":{"code":404,"message":"missing ns","type":"NoSuchNamespaceException"}}),
            );
        }

        if req.method == "POST" && req.target == "/v1/catalog-a/namespaces" {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            assert_eq!(body["namespace"], json!(["analytics", "sales"]));
            namespace_created_srv.store(true, Ordering::Release);
            return ("200 OK", json!({"namespace": ["analytics", "sales"]}));
        }

        if req.method == "POST" && req.target == "/v1/catalog-a/namespaces/analytics%1Fsales/tables"
        {
            if req
                .headers
                .get("x-iceberg-access-delegation")
                .map(String::as_str)
                == Some("vended-credentials")
            {
                saw_delegation_srv.store(true, Ordering::Release);
            }
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let meta = json!({
                "format-version": 3,
                "table-uuid": "11111111-2222-3333-4444-555555555555",
                "location": table_location_srv,
                "last-sequence-number": 0,
                "last-updated-ms": 1,
                "last-column-id": 1,
                "current-schema-id": 0,
                "schemas": [body["schema"]],
                "default-spec-id": 0,
                "partition-specs": [{"spec-id": 0, "fields": []}],
                "last-partition-id": 999,
                "default-sort-order-id": 0,
                "sort-orders": [{"order-id": 0, "fields": []}],
                "properties": body["properties"],
                "snapshots": [],
                "refs": {}
            });
            *stored_metadata_srv.lock().unwrap() = Some(meta.clone());
            return (
                "200 OK",
                json!({
                    "metadata-location": format!("{table_location_srv}/metadata/00000-init.metadata.json"),
                    "metadata": meta,
                    "config": {}
                }),
            );
        }

        if req.method == "GET"
            && req.target == "/v1/catalog-a/namespaces/analytics%1Fsales/tables/orders"
        {
            // Force a single 401 on the first GET after table creation to prove automatic
            // OAuth2 token refresh and transparent retry.
            let guard = stored_metadata_srv.lock().unwrap();
            if let Some(meta) = guard.as_ref() {
                if !forced_401_srv.swap(true, Ordering::AcqRel) {
                    return (
                        "401 Unauthorized",
                        json!({"error":{"code":401,"message":"expired","type":"NotAuthorizedException"}}),
                    );
                }
                return (
                    "200 OK",
                    json!({
                        "metadata-location": format!("{table_location_srv}/metadata/00000-init.metadata.json"),
                        "metadata": meta,
                        "config": {}
                    }),
                );
            }
            return (
                "404 Not Found",
                json!({"error":{"code":404,"message":"no table","type":"NoSuchTableException"}}),
            );
        }

        (
            "404 Not Found",
            json!({"error":{"code":404,"message": format!("unhandled {} {}", req.method, req.target)}}),
        )
    });

    let aimd = Arc::new(S3AimdLimiter::new(AimdConfig::default()));
    let catalog = RestCatalog::from_config(
        RestCatalogConfig {
            uri: server.addr.clone(),
            warehouse: Some("wh_prod".into()),
            prefix: None,
            namespace: "analytics.sales".into(),
            table: "orders".into(),
            location: None,
            auth: RestAuth::Oauth2 {
                token_url: None,
                client_id: "postberg-client".into(),
                client_secret: "super-secret".into(),
                scope: Some("catalog".into()),
                audience: None,
            },
            s3_endpoint: None,
            s3_region: None,
            s3_url_style: S3UrlStyle::Auto,
            aws_options: AwsOptions::default(),
        },
        aimd,
    )?;

    let state = State {
        version: 3,
        slot: "slot".into(),
        schema: json!({
            "type": "struct",
            "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": true, "type": "int"}],
            "identifier-field-ids": [1]
        }),
        last_column: 1,
        ..Default::default()
    };
    catalog.prepare(&state)?;
    assert!(namespace_created.load(Ordering::Acquire));
    assert!(saw_delegation_header.load(Ordering::Acquire));

    // Triggers one forced 401 -> OAuth2 refresh -> retry succeeds with tok-2!
    let meta = catalog.metadata()?;
    assert_eq!(meta["table-uuid"], "11111111-2222-3333-4444-555555555555");
    assert_eq!(oauth_calls.load(Ordering::SeqCst), 2);
    assert_eq!(catalog.store().root(), table_location);
    Ok(())
}

#[test]
fn rest_catalog_bearer_auth_and_conflict_error_classification() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let location = format!("file://{}", dir.path().display());
    let server = MockRestServer::start(move |req| {
        let auth = req.headers.get("authorization").map(String::as_str);
        if auth != Some("Bearer good-token") {
            return (
                "401 Unauthorized",
                json!({"error":{"code":401,"message":"unauthorized","type":"NotAuthorizedException"}}),
            );
        }
        if req.method == "GET" && req.target == "/v1/config" {
            return ("200 OK", json!({"defaults": {}, "overrides": {}}));
        }
        if req.method == "POST" && req.target == "/v1/namespaces/public/tables/orders" {
            return (
                "409 Conflict",
                json!({"error":{"code":409,"message":"stale ref","type":"CommitFailedException"}}),
            );
        }
        (
            "404 Not Found",
            json!({"error":{"code":404,"message":"missing"}}),
        )
    });

    let aimd = Arc::new(S3AimdLimiter::new(AimdConfig::default()));
    // Bad bearer token fails cleanly on /v1/config without looping.
    let bad = RestCatalog::from_config(
        RestCatalogConfig {
            uri: server.addr.clone(),
            warehouse: None,
            prefix: None,
            namespace: "public".into(),
            table: "orders".into(),
            location: Some(location.clone()),
            auth: RestAuth::Bearer("wrong-token".into()),
            s3_endpoint: None,
            s3_region: None,
            s3_url_style: S3UrlStyle::Auto,
            aws_options: AwsOptions::default(),
        },
        aimd.clone(),
    );
    assert!(bad.is_err());

    let catalog = RestCatalog::from_config(
        RestCatalogConfig {
            uri: server.addr.clone(),
            warehouse: None,
            prefix: None,
            namespace: "public".into(),
            table: "orders".into(),
            location: Some(location),
            auth: RestAuth::Bearer("good-token".into()),
            s3_endpoint: None,
            s3_region: None,
            s3_url_style: S3UrlStyle::Auto,
            aws_options: AwsOptions::default(),
        },
        aimd,
    )?;
    let err = catalog
        .submit(&json!({"requirements": [], "updates": []}))
        .unwrap_err();
    assert!(
        find_error::<CatalogRejection>(&err).is_some(),
        "expected CatalogRejection for 409 conflict, got {err}"
    );
    Ok(())
}

#[test]
fn s3_url_style_and_s3a_uri_addressing() -> Result<()> {
    let creds = AwsCredentials {
        access_key_id: "ak".into(),
        secret_access_key: "sk".into(),
        session_token: None,
        expiration_ms: None,
    };
    let aws_session = S3Session {
        endpoint: None,
        region: "us-west-2".into(),
        credentials: creds.clone(),
    };
    assert_eq!(
        aws_session.url_with_style("my-bucket", "wh/data.parquet", S3UrlStyle::Auto),
        "https://my-bucket.s3.us-west-2.amazonaws.com/wh/data.parquet"
    );
    assert_eq!(
        aws_session.url_with_style("my-bucket", "wh/data.parquet", S3UrlStyle::Path),
        "https://s3.us-west-2.amazonaws.com/my-bucket/wh/data.parquet"
    );
    let custom_session = S3Session {
        endpoint: Some("http://minio.local:9000".into()),
        region: "us-east-1".into(),
        credentials: creds.clone(),
    };
    assert_eq!(
        custom_session.url_with_style("my-bucket", "wh/data.parquet", S3UrlStyle::Auto),
        "http://minio.local:9000/my-bucket/wh/data.parquet"
    );
    assert_eq!(
        custom_session.url_with_style("my-bucket", "wh/data.parquet", S3UrlStyle::VirtualHost),
        "http://my-bucket.minio.local:9000/wh/data.parquet"
    );

    // `s3a://` URIs parse cleanly alongside `s3://`.
    let store = S3Store::from_aws_options(
        Some("http://127.0.0.1:9000"),
        "s3a://lake-bucket/warehouse/raw",
        AwsOptions {
            region: Some("us-east-1".into()),
            profile: None,
            credentials: Some(creds),
        },
    )?
    .with_url_style(S3UrlStyle::Path);
    assert_eq!(store.root(), "s3a://lake-bucket/warehouse/raw");
    Ok(())
}

#[test]
fn rest_catalog_non_idempotent_401_invalidates_oauth2_without_retrying() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let canonical = dir.path().canonicalize().unwrap();
    let location = format!("file://{}", canonical.display());
    let location_srv = location.clone();

    let oauth_calls = Arc::new(AtomicUsize::new(0));
    let oauth_calls_srv = oauth_calls.clone();
    let submit_calls = Arc::new(AtomicUsize::new(0));
    let submit_calls_srv = submit_calls.clone();

    let server = MockRestServer::start(move |req| {
        if req.method == "POST" && req.target == "/v1/oauth/tokens" {
            let n = oauth_calls_srv.fetch_add(1, Ordering::SeqCst) + 1;
            return (
                "200 OK",
                json!({
                    "access_token": format!("tok-{n}"),
                    "token_type": "bearer",
                    "expires_in": 3600
                }),
            );
        }
        let auth = req
            .headers
            .get("authorization")
            .cloned()
            .unwrap_or_default();
        if req.method == "GET" && req.target == "/v1/config" {
            assert_eq!(auth, "Bearer tok-1");
            return ("200 OK", json!({"defaults": {}, "overrides": {}}));
        }
        if req.method == "POST" && req.target == "/v1/namespaces/public/tables/orders" {
            submit_calls_srv.fetch_add(1, Ordering::SeqCst);
            // Simulate early token revocation on a non-idempotent commit POST.
            return (
                "401 Unauthorized",
                json!({"error":{"code":401,"message":"token revoked","type":"NotAuthorizedException"}}),
            );
        }
        if req.method == "GET" && req.target == "/v1/namespaces/public/tables/orders" {
            // Must arrive with freshly minted tok-2 (not stale cached tok-1!).
            assert_eq!(auth, "Bearer tok-2");
            return (
                "200 OK",
                json!({
                    "metadata-location": format!("{location_srv}/metadata/v1.metadata.json"),
                    "metadata": {
                        "format-version": 3,
                        "table-uuid": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
                        "location": location_srv,
                        "last-sequence-number": 0,
                        "last-updated-ms": 1,
                        "last-column-id": 1,
                        "current-schema-id": 0,
                        "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
                        "default-spec-id": 0,
                        "partition-specs": [{"spec-id": 0, "fields": []}],
                        "last-partition-id": 999,
                        "default-sort-order-id": 0,
                        "sort-orders": [{"order-id": 0, "fields": []}],
                        "properties": {},
                        "snapshots": [],
                        "refs": {}
                    }
                }),
            );
        }
        (
            "404 Not Found",
            json!({"error":{"code":404,"message":"missing"}}),
        )
    });

    let aimd = Arc::new(S3AimdLimiter::new(AimdConfig::default()));
    let catalog = RestCatalog::from_config(
        RestCatalogConfig {
            uri: server.addr.clone(),
            warehouse: None,
            prefix: None,
            namespace: "public".into(),
            table: "orders".into(),
            location: Some(location),
            auth: RestAuth::Oauth2 {
                token_url: None,
                client_id: "cid".into(),
                client_secret: "csec".into(),
                scope: None,
                audience: None,
            },
            s3_endpoint: None,
            s3_region: None,
            s3_url_style: S3UrlStyle::Auto,
            aws_options: AwsOptions::default(),
        },
        aimd,
    )?;
    assert_eq!(oauth_calls.load(Ordering::SeqCst), 1);

    // Non-idempotent submit() fails on 401 without retrying, AND invalidates cached tok-1.
    assert!(
        catalog
            .submit(&json!({"requirements": [], "updates": []}))
            .is_err()
    );
    assert_eq!(
        submit_calls.load(Ordering::SeqCst),
        1,
        "non-idempotent commit must NOT be retried on 401"
    );

    // Next call must immediately fetch a fresh OAuth2 token (tok-2) instead of reusing tok-1.
    let meta = catalog.metadata()?;
    assert_eq!(meta["table-uuid"], "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
    assert_eq!(oauth_calls.load(Ordering::SeqCst), 2);
    Ok(())
}
