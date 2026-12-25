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

//! AWS Iceberg REST catalogs assign the physical table location on create.
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::time::Duration;

use bytes::Bytes;
use exn::OptionExt;
use exn::ResultExt;
use exn::bail;
use exn::ensure;
use reqwest::blocking::Client;
use reqwest::blocking::RequestBuilder;
use reqwest::blocking::Response;
use reqwest::redirect::Policy;
use serde::Deserialize;
use serde_json::Map;
use serde_json::Value;
use serde_json::json;

use crate::AimdError;
use crate::AwsCredentials;
use crate::AwsOptions;
use crate::IcebergCatalog;
use crate::IcebergError;
use crate::PermitPool;
use crate::RequestSemantics;
use crate::Result;
use crate::S3AimdLimiter;
use crate::S3Session;
use crate::S3Store;
use crate::State;
use crate::Store;
use crate::aimd::parse_retry_after;
use crate::aws::encode;
use crate::aws::sign;
use crate::catalog::current;
use crate::catalog::historical;
use crate::catalog::load_state;
use crate::catalog::submitted;
use crate::credentials::expiration;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3TablesConfig {
    pub table_bucket_arn: String,
    pub region: Option<String>,
    pub namespace: String,
    pub table: String,
    pub endpoint: Option<String>,
    pub signing_service: Option<String>,
    pub aws_profile: Option<String>,
    pub iceberg_version: Option<u8>,
}

struct BucketArn<'a> {
    region: &'a str,
    account: &'a str,
    bucket: &'a str,
}

pub fn bucket_region(arn: &str) -> Result<&str> {
    Ok(parse_arn(arn)?.region)
}
fn parse_arn(arn: &str) -> Result<BucketArn<'_>> {
    let parts: Vec<_> = arn.split(':').collect();
    let ["arn", partition, "s3tables", region, account, resource] = parts.as_slice() else {
        bail!(IcebergError::new("expected S3 Tables table bucket ARN"));
    };
    let bucket = resource
        .strip_prefix("bucket/")
        .ok_or_raise(|| IcebergError::new("expected bucket/ in ARN"))?;
    ensure!(
        partition.starts_with("aws")
            && !region.is_empty()
            && !bucket.is_empty()
            && region
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-')
            && account.len() == 12
            && account.bytes().all(|c| c.is_ascii_digit())
            && !bucket.contains('/'),
        IcebergError::new("invalid S3 Tables table bucket ARN")
    );
    Ok(BucketArn {
        region,
        account,
        bucket,
    })
}

const S3_TABLES_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const S3_TABLES_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

struct SignedClient {
    http: Client,
    aimd: Arc<S3AimdLimiter>,
    region: String,
    service: String,
    options: AwsOptions,
    credentials: Mutex<AwsCredentials>,
}

impl SignedClient {
    fn credentials(&self) -> Result<AwsCredentials> {
        let mut credentials = self.credentials.lock().unwrap();
        if credentials.expiring() {
            *credentials = self.options.resolve()?.1;
        }
        Ok(credentials.clone())
    }

    fn send(
        &self,
        mut build: impl FnMut() -> RequestBuilder,
        semantics: RequestSemantics,
    ) -> Result<Response> {
        let pool = PermitPool::Control;
        let deadline = self.aimd.deadline();
        let mut attempt = 0usize;
        loop {
            let permit = self.aimd.acquire_with_deadline(pool, semantics, deadline)?;
            let remaining = self.aimd.remaining(deadline);
            if remaining.is_zero() {
                permit.record_timeout();
                return Err(crate::error::failure(AimdError::DeadlineExceeded {
                    pool,
                    semantics,
                    detail: "S3 Tables REST request deadline exceeded before send".into(),
                }));
            }
            let mut request = build()
                .timeout(remaining.min(S3_TABLES_REQUEST_TIMEOUT))
                .build()
                .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))?;
            sign(
                &mut request,
                &self.credentials()?,
                &self.region,
                &self.service,
            )?;
            let response = match self.http.execute(request) {
                Ok(resp) => resp,
                Err(err) => {
                    if err.is_timeout() || self.aimd.remaining(deadline).is_zero() {
                        permit.record_timeout();
                        return Err(crate::error::transport_failure(
                            AimdError::DeadlineExceeded {
                                pool,
                                semantics,
                                detail: format!("S3 Tables REST timeout: {err}"),
                            },
                            err,
                        ));
                    }
                    permit.release();
                    if semantics == RequestSemantics::Idempotent
                        && attempt < self.aimd.config().max_idempotent_retries
                    {
                        let backoff = self.aimd.backoff_duration(attempt, None);
                        let left = self.aimd.remaining(deadline);
                        if left.is_zero() || backoff >= left {
                            self.aimd.record_timeout_counter(pool);
                            return Err(crate::error::transport_failure(
                                AimdError::DeadlineExceeded {
                                    pool,
                                    semantics,
                                    detail: format!("S3 Tables REST retry timeout: {err}"),
                                },
                                err,
                            ));
                        }
                        if !self.aimd.sleep_backoff(backoff) {
                            return Err(crate::error::failure(err));
                        }
                        attempt += 1;
                        continue;
                    }
                    if semantics == RequestSemantics::Idempotent {
                        return Err(crate::error::failure(err));
                    }
                    return Err(crate::error::transport_failure(
                        AimdError::UnknownOutcome {
                            pool,
                            status: None,
                            detail: format!("S3 Tables REST transport error: {err}"),
                        },
                        err,
                    ));
                }
            };
            let code = response.status().as_u16();
            if S3AimdLimiter::is_throttle_status(code) {
                let retry_after = parse_retry_after(&response);
                drop(response);
                let backoff = permit.record_throttle(attempt, retry_after);
                if semantics == RequestSemantics::UnknownOutcome {
                    return Err(crate::error::failure(AimdError::UnknownOutcome {
                        pool,
                        status: Some(code),
                        detail: format!("S3 Tables REST throttled with HTTP {code}"),
                    }));
                }
                if attempt >= self.aimd.config().max_idempotent_retries {
                    return Err(crate::error::failure(AimdError::Throttled {
                        pool,
                        semantics,
                        status: code,
                    }));
                }
                let left = self.aimd.remaining(deadline);
                if left.is_zero() || backoff >= left {
                    self.aimd.record_timeout_counter(pool);
                    return Err(crate::error::failure(AimdError::DeadlineExceeded {
                        pool,
                        semantics,
                        detail: format!("S3 Tables REST backoff exceeded deadline (HTTP {code})"),
                    }));
                }
                if !self.aimd.sleep_backoff(backoff) {
                    return Err(crate::error::failure(AimdError::Throttled {
                        pool,
                        semantics,
                        status: code,
                    }));
                }
                attempt += 1;
                continue;
            }
            if matches!(code, 200 | 404 | 409) {
                permit.record_success();
            } else {
                permit.release();
            }
            return Ok(response);
        }
    }
}

fn success(response: Response) -> Result<Response> {
    if response.status() != 200 {
        bail!(IcebergError::new(format!(
            "Iceberg REST {}",
            response.status()
        )));
    }
    Ok(response)
}

fn delegated(request: RequestBuilder) -> RequestBuilder {
    request.header("X-Iceberg-Access-Delegation", "vended-credentials")
}

/// Build the AWS S3 Tables `CreateTable` request payload with Postberg ownership properties.
pub fn s3_tables_create_table_payload(name: &str, initial: &State) -> Value {
    json!({
        "name": name,
        "schema": initial.schema,
        "properties": crate::catalog::initial_table_properties(initial.version),
    })
}

struct Table {
    client: SignedClient,
    base: String,
    name: String,
    settings: Map<String, Value>,
    direct_iam: bool,
}

impl Table {
    fn url(&self) -> String {
        format!("{}/{}", self.base, encode(&self.name))
    }

    fn get(&self) -> Result<Option<Value>> {
        let url = self.url();
        let response = self.client.send(
            || delegated(self.client.http.get(&url)),
            RequestSemantics::Idempotent,
        )?;
        if response.status() == 404 {
            return Ok(None);
        }
        Ok(Some(crate::catalog::catalog_json(success(response)?)?))
    }

    fn reload(&self) -> Result<Value> {
        self.get()?
            .ok_or_raise(|| IcebergError::new("managed Iceberg table disappeared"))
    }

    fn create(&self, initial: &State) -> Result<Value> {
        let payload = s3_tables_create_table_payload(&self.name, initial);
        let response = self.client.send(
            || delegated(self.client.http.post(&self.base).json(&payload)),
            RequestSemantics::UnknownOutcome,
        )?;
        if response.status() == 409 {
            return self.reload();
        }
        let created: Value = crate::catalog::catalog_json(success(response)?)?;
        // Some catalogs only vend credentials on LoadTable.
        if created["metadata"]["location"].is_null() || vending_config(&created).is_none() {
            return self.reload();
        }
        Ok(created)
    }

    fn session(&self, result: &Value) -> Result<S3Session> {
        let config = vending_config(result);
        let setting = |key: &str| {
            config
                .and_then(|v| v.get(key))
                .or_else(|| result["config"].get(key))
                .or_else(|| self.settings.get(key))
                .and_then(Value::as_str)
        };
        let region = setting("s3.region")
            .or_else(|| setting("client.region"))
            .unwrap_or(&self.client.region)
            .to_owned();
        let endpoint = setting("s3.endpoint").map(str::to_owned);
        // The native AWS endpoint also supports direct IAM data access. Never
        // forward the caller's credentials to a custom/vended endpoint.
        if config.is_none() && self.direct_iam && endpoint.is_none() {
            return Ok(S3Session {
                region,
                endpoint,
                credentials: self.client.credentials()?,
            });
        }
        let config =
            config.ok_or_raise(|| IcebergError::new("catalog did not vend S3 credentials"))?;
        let required = |key: &str| {
            config[key]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .ok_or_raise(|| IcebergError::new(format!("missing vended {key}")))
        };
        let mut expiration_ms = None;
        for key in [
            "expiration-time",
            "s3.session-token-expires-at-ms",
            "s3.expiration-time",
            "s3.session-token-expires-at",
        ] {
            let value = config.get(key).or_else(|| result.get(key));
            if let Some(value) = value.filter(|v| !v.is_null()) {
                expiration_ms = Some(expiration(
                    &value
                        .as_str()
                        .map_or_else(|| value.to_string(), str::to_owned),
                )?);
                break;
            }
        }
        Ok(S3Session {
            region,
            endpoint,
            credentials: AwsCredentials {
                access_key_id: required("s3.access-key-id")?,
                secret_access_key: required("s3.secret-access-key")?,
                session_token: Some(required("s3.session-token")?),
                expiration_ms,
            },
        })
    }
}

fn vending_config(result: &Value) -> Option<&Value> {
    let config = &result["config"];
    if [
        "s3.access-key-id",
        "s3.secret-access-key",
        "s3.session-token",
    ]
    .iter()
    .any(|k| config.get(k).is_some())
    {
        return Some(config);
    }
    let location = result["metadata"]["location"].as_str()?;
    result["storage-credentials"]
        .as_array()?
        .iter()
        .filter_map(|entry| {
            Some((
                entry["prefix"].as_str()?.trim_end_matches('/'),
                &entry["config"],
            ))
        })
        .filter(|(p, _)| location == *p || location.starts_with(&format!("{p}/")))
        .max_by_key(|(p, _)| p.len())
        .map(|(_, cfg)| cfg)
}

struct Binding {
    uuid: String,
    store: S3Store,
}

// IcebergCatalog exposes a stable Store handle, even before the first schema
// is known. No object access is possible until CreateTable/LoadTable succeeds.
#[derive(Default)]
struct ManagedStore(OnceLock<Binding>);

impl ManagedStore {
    fn bound(&self) -> Result<&S3Store> {
        Ok(&self
            .0
            .get()
            .ok_or_raise(|| IcebergError::new("S3 table is not initialized"))?
            .store)
    }
}
impl Store for ManagedStore {
    fn get_with_etag(&self, path: &str, limit: usize) -> Result<Option<(Bytes, crate::ETag)>> {
        self.bound()?.get_with_etag(path, limit)
    }
    fn put_if_match(&self, path: &str, b: Vec<u8>, etag: &str) -> Result<crate::ETag> {
        self.bound()?.put_if_match(path, b, etag)
    }
    fn put_if_none_match(&self, path: &str, b: Vec<u8>) -> Result<crate::ETag> {
        self.bound()?.put_if_none_match(path, b)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        self.bound()?.list_prefix(prefix)
    }
    fn for_each_prefix(
        &self,
        prefix: &str,
        visit: &mut dyn FnMut(String) -> Result<()>,
    ) -> Result<()> {
        self.bound()?.for_each_prefix(prefix, visit)
    }
    fn delete(&self, path: &str) -> Result<()> {
        self.bound()?.delete(path)
    }
    fn root(&self) -> &str {
        self.0.get().map_or("", |b| b.store.root())
    }
    fn get(&self, path: &str) -> Result<Bytes> {
        self.bound()?.get(path)
    }
    fn get_bounded(&self, path: &str, limit: usize) -> Result<Bytes> {
        self.bound()?.get_bounded(path, limit)
    }
    fn get_uncached(&self, path: &str, limit: usize) -> Result<Bytes> {
        self.bound()?.get_uncached(path, limit)
    }
    fn get_delete(&self, path: &str, limit: usize) -> Result<Bytes> {
        self.bound()?.get_delete(path, limit)
    }
    fn put(&self, path: &str, bytes: Vec<u8>) -> Result<()> {
        self.bound()?.put(path, bytes)
    }
    fn point(
        &self,
        path: &str,
        size: u64,
        pos: u32,
        ids: &[i32],
    ) -> Result<arrow_array::RecordBatch> {
        self.bound()?.point(path, size, pos, ids)
    }
    fn range(&self, path: &str, offset: usize, len: usize, size: u64) -> Result<Bytes> {
        self.bound()?.range(path, offset, len, size)
    }
}

pub struct S3TablesCatalog {
    policy: Option<(crate::Retention, bool)>,
    table: Arc<Table>,
    store: Arc<ManagedStore>,
}

impl S3TablesCatalog {
    pub fn governed(mut self, policy: crate::Retention, managed_compaction: bool) -> Self {
        self.policy = Some((policy, managed_compaction));
        self
    }
    fn check(&self, meta: &Value, id: u64) -> Result<()> {
        if let Some((policy, managed)) = self.policy {
            if managed {
                crate::validate_managed_schema(&meta["schemas"])?;
            }
            let now = u64::try_from(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .or_raise(|| IcebergError::new("invalid system time"))?
                    .as_millis(),
            )
            .or_raise(|| IcebergError::new("integer out of range"))?;
            policy.acquire(meta, id, now)?;
        } else {
            bail!(IcebergError::new("missing S3 Tables retention policy"));
        }
        Ok(())
    }
    pub fn new(config: &S3TablesConfig) -> Result<Self> {
        Self::with_credentials(config, None)
    }

    pub fn with_credentials(
        config: &S3TablesConfig,
        credentials: Option<AwsCredentials>,
    ) -> Result<Self> {
        Self::with_credentials_and_aimd(config, credentials, Arc::new(S3AimdLimiter::default()))
    }

    pub fn with_credentials_and_aimd(
        config: &S3TablesConfig,
        credentials: Option<AwsCredentials>,
        aimd: Arc<S3AimdLimiter>,
    ) -> Result<Self> {
        let arn = parse_arn(&config.table_bucket_arn)?;
        let service = config.signing_service.as_deref().unwrap_or("s3tables");
        let warehouse = match service {
            "s3tables" => config.table_bucket_arn.clone(),
            "glue" => format!("{}:s3tablescatalog/{}", arn.account, arn.bucket),
            _ => bail!(IcebergError::new(
                "signing_service must be s3tables or glue"
            )),
        };
        ensure!(
            matches!(config.iceberg_version, None | Some(2 | 3)),
            IcebergError::new("expected Iceberg version 2 or 3")
        );
        for name in [&config.namespace, &config.table] {
            ensure!(
                !matches!(name.as_str(), "" | "." | ".."),
                IcebergError::new("invalid namespace or table")
            );
        }
        let options = AwsOptions {
            region: Some(config.region.as_deref().unwrap_or(arn.region).into()),
            profile: config.aws_profile.clone(),
            credentials,
        };
        let (region, credentials) = options.resolve()?;
        let default = format!("https://{service}.{region}.amazonaws.com/iceberg");
        let endpoint = config
            .endpoint
            .as_deref()
            .unwrap_or(&default)
            .trim_end_matches('/');
        let client = SignedClient {
            http: Client::builder()
                .redirect(Policy::none())
                .connect_timeout(S3_TABLES_CONNECT_TIMEOUT)
                .timeout(S3_TABLES_REQUEST_TIMEOUT)
                .build()
                .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))?,
            aimd,
            region,
            service: service.into(),
            options,
            credentials: Mutex::new(credentials),
        };
        let url = format!("{endpoint}/v1/config?warehouse={}", encode(&warehouse));
        let cfg: Value = crate::catalog::catalog_json(success(
            client.send(|| client.http.get(&url), RequestSemantics::Idempotent)?,
        )?)?;
        let mut settings = Map::new();
        for layer in ["defaults", "overrides"] {
            if let Some(map) = cfg[layer].as_object() {
                settings.extend(map.clone());
            }
        }
        let fallback = encode(&warehouse);
        let prefix = settings
            .get("prefix")
            .and_then(Value::as_str)
            .unwrap_or(&fallback);
        // A returned REST prefix is already a path. Also accept a raw warehouse.
        let prefix = if prefix == warehouse {
            &fallback
        } else {
            prefix.trim_matches('/')
        };
        let root = format!("{endpoint}/v1");
        let namespaces = if prefix.is_empty() {
            format!("{root}/namespaces")
        } else {
            format!("{root}/{prefix}/namespaces")
        };
        let namespace = format!("{namespaces}/{}", encode(&config.namespace));
        let response = client.send(|| client.http.get(&namespace), RequestSemantics::Idempotent)?;
        if response.status() == 404 {
            let body = json!({"namespace":[config.namespace],"properties":{}});
            let response = client.send(
                || client.http.post(&namespaces).json(&body),
                RequestSemantics::UnknownOutcome,
            )?;
            if response.status() != 409 {
                success(response)?;
            }
        } else {
            success(response)?;
        }
        Ok(Self {
            policy: None,
            table: Arc::new(Table {
                client,
                base: format!("{namespace}/tables"),
                name: config.table.clone(),
                settings,
                direct_iam: service == "s3tables" && endpoint == default,
            }),
            store: Arc::default(),
        })
    }

    fn bind(&self, result: &Value) -> Result<()> {
        let meta = &result["metadata"];
        let uuid = meta["table-uuid"]
            .as_str()
            .ok_or_raise(|| IcebergError::new("missing table UUID"))?;
        let location = meta["location"]
            .as_str()
            .ok_or_raise(|| IcebergError::new("missing managed location"))?
            .trim_end_matches('/');
        if self.store.0.get().is_none() {
            let table = self.table.clone();
            let pinned = (uuid.to_owned(), location.to_owned());
            let session = table.session(result)?;
            let aimd = table.client.aimd.clone();
            let store = S3Store::with_refresh(location, session, move || {
                let result = table.reload()?;
                let meta = &result["metadata"];
                ensure!(
                    meta["table-uuid"] == pinned.0
                        && meta["location"].as_str().map(|l| l.trim_end_matches('/'))
                            == Some(&pinned.1),
                    IcebergError::new("S3 table changed during credential refresh")
                );
                table.session(&result)
            })?
            .with_aimd(aimd)
            .with_aimd_managed_refresh();
            let _ = self.store.0.set(Binding {
                uuid: uuid.into(),
                store,
            });
        }
        let bound = self.store.0.get().unwrap();
        ensure!(
            bound.uuid == uuid && bound.store.root() == location,
            IcebergError::new("S3 table identity changed")
        );
        Ok(())
    }
}

impl IcebergCatalog for S3TablesCatalog {
    fn retention(&self) -> Option<crate::Retention> {
        self.policy.map(|(p, _)| p)
    }
    fn acquire(&self, id: u64) -> Result<()> {
        if matches!(self.policy, Some((crate::Retention::Catalog { .. }, _))) {
            self.check(&self.metadata()?, id)?;
        }
        Ok(())
    }
    fn store(&self) -> Arc<dyn Store> {
        self.store.clone()
    }

    fn prepare(&self, initial: &State) -> Result<()> {
        if self.policy.is_some_and(|(_, managed)| managed) {
            crate::validate_managed_schema(&initial.schema)?;
        }
        self.check(&Value::Null, 0)?;
        let result = match self.table.get()? {
            Some(value) => value,
            None => self.table.create(initial)?,
        };
        let meta = &result["metadata"];
        crate::catalog::check_postberg_ownership(&self.table.name, meta)?;
        ensure!(
            current(meta) == 0 && meta["format-version"] == initial.version,
            IcebergError::new("expected empty table with matching format")
        );
        self.bind(&result)
    }

    fn load(&self) -> Result<Option<State>> {
        let Some(result) = self.table.get()? else {
            ensure!(
                self.store.0.get().is_none(),
                IcebergError::new("managed Iceberg table disappeared")
            );
            return Ok(None);
        };
        self.bind(&result)?;
        self.check(&result["metadata"], current(&result["metadata"]))?;
        load_state(self.store.as_ref(), &result["metadata"])
    }

    fn historical(&self, id: u64) -> Result<Option<State>> {
        let result = self.table.reload()?;
        self.bind(&result)?;
        self.check(&result["metadata"], id)?;
        historical(self.store.as_ref(), &result["metadata"], id)
    }

    fn metadata(&self) -> Result<Value> {
        Ok(self.metadata_with_location()?.0)
    }

    fn metadata_with_location(&self) -> Result<(Value, Option<String>)> {
        let Some(mut result) = self.table.get()? else {
            return Ok((Value::Null, None));
        };
        self.bind(&result)?;
        self.check(&result["metadata"], current(&result["metadata"]))?;
        let location = result["metadata-location"].as_str().map(str::to_owned);
        Ok((result["metadata"].take(), location))
    }
    fn submit(&self, body: &Value) -> Result<()> {
        if self.policy.is_some_and(|(_, managed)| managed) {
            for update in body["updates"]
                .as_array()
                .ok_or_raise(|| IcebergError::new("missing updates"))?
            {
                if let Some(schema) = update.get("schema") {
                    crate::validate_managed_schema(schema)?;
                }
            }
        }
        let client = &self.table.client;
        let url = self.table.url();
        submitted(
            client.send(
                || client.http.post(&url).json(body),
                RequestSemantics::UnknownOutcome,
            )?,
            body,
        )
    }
}

#[test]
fn arn_region() -> Result<()> {
    let arn = parse_arn("arn:aws:s3tables:eu-west-1:123456789012:bucket/test")?;
    assert_eq!(arn.region, "eu-west-1");
    assert_eq!(arn.bucket, "test");
    assert!(parse_arn("arn:aws:s3:::bucket/test").is_err());
    assert!(parse_arn("arn:aws:s3tables::123456789012:bucket/test").is_err());
    Ok(())
}

#[test]
fn s3_tables_client_enforces_control_pool_and_bounded_timeout() {
    use std::net::TcpListener;
    use std::thread;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = std::sync::mpsc::channel::<()>();
    let srv = thread::spawn(move || {
        let (_stream, _) = listener.accept().unwrap();
        // Hold socket open without replying until client times out and test signals release.
        let _ = rx.recv_timeout(Duration::from_secs(5));
    });

    let cfg = crate::AimdConfig {
        control_initial_limit: 2,
        control_min_limit: 1,
        request_deadline: Duration::from_millis(120),
        ..Default::default()
    };
    let aimd = Arc::new(S3AimdLimiter::new(cfg));
    let started = std::time::Instant::now();
    let err = S3TablesCatalog::with_credentials_and_aimd(
        &S3TablesConfig {
            table_bucket_arn: "arn:aws:s3tables:us-east-1:123456789012:bucket/demo".into(),
            region: Some("us-east-1".into()),
            namespace: "ns".into(),
            table: "t".into(),
            endpoint: Some(format!("http://{addr}")),
            signing_service: None,
            aws_profile: None,
            iceberg_version: Some(3),
        },
        Some(AwsCredentials {
            access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            session_token: None,
            expiration_ms: None,
        }),
        aimd.clone(),
    )
    .err()
    .expect("stalled S3 Tables REST server must time out within AIMD deadline");
    let _ = tx.send(());
    srv.join().unwrap();

    assert!(
        started.elapsed() < Duration::from_secs(2),
        "S3TablesCatalog must not hang; elapsed={:?}, err={err:#}",
        started.elapsed()
    );
    assert!(
        aimd.snapshot(PermitPool::Control).timeout_events >= 1,
        "S3TablesCatalog REST timeouts must be accounted on PermitPool::Control"
    );
    assert_eq!(aimd.snapshot(PermitPool::Control).in_flight, 0);
}

#[test]
fn s3_tables_vended_store_refresh_does_not_deadlock_control_pool_limit_one() {
    use std::io::BufRead;
    use std::io::BufReader;
    use std::io::Write;
    use std::net::TcpListener;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::thread;

    let s3_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let s3_addr = s3_listener.local_addr().unwrap();
    let s3_srv = thread::spawn(move || {
        if let Ok((mut stream, _)) = s3_listener.accept() {
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            let _ = reader.read_line(&mut line);
            loop {
                let mut h = String::new();
                if reader.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                    break;
                }
            }
            let body = b"hello-vended";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"e1\"\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.write_all(body);
        }
    });

    let rest_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let rest_addr = rest_listener.local_addr().unwrap();
    let table_gets = Arc::new(AtomicUsize::new(0));
    let table_gets_srv = table_gets.clone();
    let rest_srv = thread::spawn(move || {
        for _ in 0..4 {
            let Ok((mut stream, _)) = rest_listener.accept() else {
                break;
            };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut req_line = String::new();
            if reader.read_line(&mut req_line).unwrap_or(0) == 0 {
                break;
            }
            loop {
                let mut h = String::new();
                if reader.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                    break;
                }
            }
            let path = req_line.split_whitespace().nth(1).unwrap_or("");
            let body = if path.starts_with("/v1/config") {
                serde_json::to_vec(&json!({
                    "defaults": {},
                    "overrides": {"prefix": "pfx"}
                }))
                .unwrap()
            } else if path.ends_with("/namespaces/ns") {
                serde_json::to_vec(&json!({"namespace": ["ns"], "properties": {}})).unwrap()
            } else {
                let n = table_gets_srv.fetch_add(1, Ordering::SeqCst);
                // First LoadTable vends already-expired credentials (`expiration_ms = 1`);
                // refresh LoadTable vends long-lived credentials (`expiration_ms = u64::MAX`).
                let exp = if n == 0 {
                    "1970-01-01T00:00:01Z"
                } else {
                    "2099-01-01T00:00:00Z"
                };
                serde_json::to_vec(&json!({
                    "metadata-location": "s3://demo-bucket/tbl/metadata/v1.metadata.json",
                    "metadata": {
                        "format-version": 3,
                        "table-uuid": "11111111-2222-4333-8444-555555555555",
                        "location": "s3://demo-bucket/tbl",
                        "last-sequence-number": 0,
                        "last-updated-ms": 1,
                        "last-column-id": 1,
                        "current-schema-id": 0,
                        "schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]}],
                        "default-spec-id": 0,
                        "partition-specs": [{"spec-id": 0, "fields": []}],
                        "last-partition-id": 999,
                        "default-sort-order-id": 0,
                        "sort-orders": [{"order-id": 0, "fields": []}],
                        "properties": {"goose.managed_by": "postberg"},
                        "snapshots": []
                    },
                    "config": {
                        "s3.region": "us-east-1",
                        "s3.endpoint": format!("http://{s3_addr}"),
                        "s3.access-key-id": "AKIAIOSFODNN7EXAMPLE",
                        "s3.secret-access-key": "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
                        "s3.session-token": format!("tok-{n}"),
                        "s3.session-token-expires-at": exp
                    }
                }))
                .unwrap()
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.write_all(&body);
        }
    });

    // Strict `control_initial_limit = 1` (1-vCPU): previously deadlocked when `S3Store::session()`
    // held a Control permit while calling `table.reload()` -> `SignedClient::send()` on the same
    // aimd.
    let cfg = crate::AimdConfig {
        control_initial_limit: 1,
        control_min_limit: 1,
        request_deadline: Duration::from_secs(2),
        ..Default::default()
    };
    let aimd = Arc::new(S3AimdLimiter::new(cfg));
    let cat = S3TablesCatalog::with_credentials_and_aimd(
        &S3TablesConfig {
            table_bucket_arn: "arn:aws:s3tables:us-east-1:123456789012:bucket/demo".into(),
            region: Some("us-east-1".into()),
            namespace: "ns".into(),
            table: "t".into(),
            endpoint: Some(format!("http://{rest_addr}")),
            signing_service: None,
            aws_profile: None,
            iceberg_version: Some(3),
        },
        Some(AwsCredentials {
            access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            session_token: None,
            expiration_ms: None,
        }),
        aimd.clone(),
    )
    .unwrap()
    .governed(
        crate::Retention::postberg(crate::Exclusion::InceptionExclusion, false),
        false,
    );

    // First `metadata()` binds `ManagedStore` with already-expired STS credentials.
    let _ = cat.metadata().unwrap();
    // Fetching an object triggers `S3Store::session()` -> `table.reload()` under `control_limit =
    // 1`.
    let started = std::time::Instant::now();
    let got = cat
        .store()
        .get("s3://demo-bucket/tbl/data/probe.parquet")
        .unwrap();
    rest_srv.join().unwrap();
    s3_srv.join().unwrap();

    assert_eq!(got.as_ref(), b"hello-vended");
    assert_eq!(table_gets.load(Ordering::SeqCst), 2);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "vended refresh deadlocked under control_limit=1: elapsed={:?}",
        started.elapsed()
    );
    assert_eq!(aimd.snapshot(PermitPool::Control).in_flight, 0);
}
