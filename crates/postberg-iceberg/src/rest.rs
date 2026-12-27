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

//! Apache Iceberg REST Catalog client supporting both legacy direct `tables_url`
//! endpoints and full REST `/v1/config` discovery, Bearer/OAuth2/SigV4 auth,
//! automatic namespace creation, vended S3 credentials, `s3a://`, and `S3UrlStyle`.

use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use bytes::Bytes;
use exn::OptionExt;
use exn::ResultExt;
use exn::bail;
use exn::ensure;
use reqwest::blocking::Client;
use reqwest::blocking::RequestBuilder;
use reqwest::blocking::Response;
use reqwest::redirect::Policy;
use serde_json::Map;
use serde_json::Value;
use serde_json::json;

use crate::AimdError;
use crate::AwsCredentials;
use crate::AwsOptions;
use crate::ETag;
use crate::IcebergCatalog;
use crate::IcebergError;
use crate::LocalStore;
use crate::PermitPool;
use crate::RequestSemantics;
use crate::Result;
use crate::S3AimdLimiter;
use crate::S3Session;
use crate::S3Store;
use crate::S3UrlStyle;
use crate::State;
use crate::Store;
use crate::aimd::parse_retry_after;
use crate::aws;
use crate::catalog::catalog_json;
use crate::catalog::check_postberg_ownership;
use crate::catalog::current;
use crate::catalog::historical;
use crate::catalog::initial_table_properties;
use crate::catalog::load_state;
use crate::catalog::rest_create_table_payload;
use crate::catalog::submitted;
use crate::credentials::expiration;

const REST_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const OAUTH_REFRESH_MARGIN_MS: u64 = 60_000;

/// Authentication scheme for an Apache Iceberg REST Catalog endpoint.
#[derive(Clone, Default)]
pub enum RestAuth {
    /// Unauthenticated REST catalog access.
    #[default]
    None,
    /// Static `Authorization: Bearer <token>` authentication.
    Bearer(String),
    /// OAuth2 `client_credentials` flow exchanging client credentials for a bearer token.
    Oauth2 {
        /// Optional explicit token endpoint; defaults to `{uri}/v1/oauth/tokens`.
        token_url: Option<String>,
        client_id: String,
        client_secret: String,
        scope: Option<String>,
        audience: Option<String>,
    },
    /// AWS SigV4 signing for REST catalog requests (e.g. AWS Glue / S3 Tables / Polaris SigV4).
    SigV4 {
        region: String,
        service: String,
        options: AwsOptions,
    },
}

impl std::fmt::Debug for RestAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => f.write_str("RestAuth::None"),
            Self::Bearer(_) => f.write_str("RestAuth::Bearer(<redacted>)"),
            Self::Oauth2 {
                token_url,
                client_id,
                scope,
                audience,
                ..
            } => f
                .debug_struct("RestAuth::Oauth2")
                .field("token_url", token_url)
                .field("client_id", client_id)
                .field("client_secret", &"<redacted>")
                .field("scope", scope)
                .field("audience", audience)
                .finish(),
            Self::SigV4 {
                region, service, ..
            } => f
                .debug_struct("RestAuth::SigV4")
                .field("region", region)
                .field("service", service)
                .field("options", &"<redacted>")
                .finish(),
        }
    }
}

/// Configuration for a full Iceberg REST Catalog table binding (with `/v1/config` discovery).
#[derive(Clone)]
pub struct RestCatalogConfig {
    /// Base REST catalog URI (for example `http://127.0.0.1:8181` or `https://cat.example/iceberg`).
    pub uri: String,
    /// Optional warehouse query parameter passed to `GET /v1/config?warehouse=...`.
    pub warehouse: Option<String>,
    /// Optional explicit REST prefix (overridden by `/v1/config` `overrides.prefix`).
    pub prefix: Option<String>,
    /// Dot-separated Iceberg namespace (for example `public` or `analytics.raw`).
    pub namespace: String,
    /// Table name inside `namespace`.
    pub table: String,
    /// Optional explicit table location (`s3://...`, `s3a://...`, `file://...`).
    /// When omitted, the REST catalog assigns the table location on creation.
    pub location: Option<String>,
    /// Authentication mode for REST catalog HTTP requests.
    pub auth: RestAuth,
    /// Fallback S3 endpoint when neither `/v1/config` nor vended table credentials specify one.
    pub s3_endpoint: Option<String>,
    /// Fallback S3 region when neither `/v1/config` nor vended table credentials specify one.
    pub s3_region: Option<String>,
    /// S3 URL addressing style (`Auto`, `Path`, or `VirtualHost`).
    pub s3_url_style: S3UrlStyle,
    /// Fallback AWS credentials / profile options for S3 object storage.
    pub aws_options: AwsOptions,
}

impl std::fmt::Debug for RestCatalogConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RestCatalogConfig")
            .field("uri", &self.uri)
            .field("warehouse", &self.warehouse)
            .field("prefix", &self.prefix)
            .field("namespace", &self.namespace)
            .field("table", &self.table)
            .field("location", &self.location)
            .field("auth", &self.auth)
            .field("s3_endpoint", &self.s3_endpoint)
            .field("s3_region", &self.s3_region)
            .field("s3_url_style", &self.s3_url_style)
            .field("aws_options", &"<redacted>")
            .finish()
    }
}

#[derive(Clone)]
struct CachedToken {
    token: String,
    expires_at_ms: u64,
}

enum AuthState {
    None,
    Bearer(String),
    Oauth2 {
        token_url: String,
        client_id: String,
        client_secret: String,
        scope: Option<String>,
        audience: Option<String>,
        cached: Mutex<Option<CachedToken>>,
    },
    SigV4 {
        region: String,
        service: String,
        options: AwsOptions,
        credentials: Mutex<AwsCredentials>,
    },
}

impl AuthState {
    fn from_config(base_uri: &str, auth: RestAuth) -> Result<Self> {
        Ok(match auth {
            RestAuth::None => Self::None,
            RestAuth::Bearer(token) => {
                ensure!(
                    !token.trim().is_empty(),
                    IcebergError::new("empty REST bearer token")
                );
                Self::Bearer(token)
            }
            RestAuth::Oauth2 {
                token_url,
                client_id,
                client_secret,
                scope,
                audience,
            } => {
                ensure!(
                    !client_id.trim().is_empty() && !client_secret.trim().is_empty(),
                    IcebergError::new("OAuth2 requires non-empty client_id and client_secret")
                );
                let url = token_url
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .unwrap_or_else(|| {
                        format!("{}/v1/oauth/tokens", base_uri.trim_end_matches('/'))
                    });
                Self::Oauth2 {
                    token_url: url,
                    client_id,
                    client_secret,
                    scope,
                    audience,
                    cached: Mutex::new(None),
                }
            }
            RestAuth::SigV4 {
                region,
                service,
                options,
            } => {
                let (resolved_region, credentials) = options.resolve()?;
                let region = if region.trim().is_empty() {
                    resolved_region
                } else {
                    region
                };
                let service = if service.trim().is_empty() {
                    "execute-api".to_owned()
                } else {
                    service
                };
                Self::SigV4 {
                    region,
                    service,
                    options,
                    credentials: Mutex::new(credentials),
                }
            }
        })
    }

    fn is_refreshable(&self) -> bool {
        matches!(self, Self::Oauth2 { .. } | Self::SigV4 { .. })
    }

    fn invalidate_oauth_token(&self) {
        if let Self::Oauth2 { cached, .. } = self {
            *cached.lock().unwrap_or_else(|e| e.into_inner()) = None;
        }
    }

    fn fetch_oauth_token(
        client: &Client,
        token_url: &str,
        client_id: &str,
        client_secret: &str,
        scope: Option<&str>,
        audience: Option<&str>,
        timeout: Duration,
    ) -> Result<CachedToken> {
        let mut form = format!(
            "grant_type=client_credentials&client_id={}&client_secret={}",
            aws::encode(client_id),
            aws::encode(client_secret)
        );
        if let Some(scope) = scope.filter(|s| !s.trim().is_empty()) {
            form.push_str("&scope=");
            form.push_str(&aws::encode(scope));
        }
        if let Some(audience) = audience.filter(|s| !s.trim().is_empty()) {
            form.push_str("&audience=");
            form.push_str(&aws::encode(audience));
        }
        let resp = client
            .post(token_url)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(form)
            .timeout(timeout)
            .send()
            .or_raise(|| IcebergError::new("OAuth2 token request failed"))?;
        let status = resp.status();
        ensure!(
            status.is_success(),
            IcebergError::new(format!("OAuth2 token endpoint returned HTTP {status}"))
        );
        let doc = catalog_json(resp)?;
        let token = doc["access_token"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_raise(|| IcebergError::new("OAuth2 response missing access_token"))?
            .to_owned();
        let expires_in_secs = doc["expires_in"].as_u64().unwrap_or(3600);
        let now_ms = now_epoch_ms()?;
        let expires_at_ms = now_ms.saturating_add(expires_in_secs.saturating_mul(1000));
        Ok(CachedToken {
            token,
            expires_at_ms,
        })
    }

    fn apply(
        &self,
        client: &Client,
        builder: RequestBuilder,
        timeout: Duration,
        force_refresh: bool,
    ) -> Result<reqwest::blocking::Request> {
        match self {
            Self::None => builder
                .timeout(timeout)
                .build()
                .or_raise(|| IcebergError::new("Iceberg HTTP request failed")),
            Self::Bearer(token) => builder
                .bearer_auth(token)
                .timeout(timeout)
                .build()
                .or_raise(|| IcebergError::new("Iceberg HTTP request failed")),
            Self::Oauth2 {
                token_url,
                client_id,
                client_secret,
                scope,
                audience,
                cached,
            } => {
                let now_ms = now_epoch_ms()?;
                let token = {
                    let mut guard = cached.lock().unwrap();
                    let valid = !force_refresh
                        && guard.as_ref().is_some_and(|c| {
                            c.expires_at_ms.saturating_sub(now_ms) > OAUTH_REFRESH_MARGIN_MS
                        });
                    if valid {
                        guard.as_ref().unwrap().token.clone()
                    } else {
                        let fetched = Self::fetch_oauth_token(
                            client,
                            token_url,
                            client_id,
                            client_secret,
                            scope.as_deref(),
                            audience.as_deref(),
                            timeout,
                        )?;
                        let tok = fetched.token.clone();
                        *guard = Some(fetched);
                        tok
                    }
                };
                builder
                    .bearer_auth(&token)
                    .timeout(timeout)
                    .build()
                    .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))
            }
            Self::SigV4 {
                region,
                service,
                options,
                credentials,
            } => {
                let creds = {
                    let mut guard = credentials.lock().unwrap();
                    if force_refresh || guard.expiring() {
                        *guard = options.resolve()?.1;
                    }
                    guard.clone()
                };
                let mut req = builder
                    .timeout(timeout)
                    .build()
                    .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))?;
                aws::sign(&mut req, &creds, region, service)?;
                Ok(req)
            }
        }
    }
}

fn now_epoch_ms() -> Result<u64> {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .or_raise(|| IcebergError::new("invalid system time"))?
            .as_millis(),
    )
    .or_raise(|| IcebergError::new("integer out of range"))
}

struct LazyRestStore(OnceLock<Arc<dyn Store>>);

impl LazyRestStore {
    fn new_eager(store: Arc<dyn Store>) -> Self {
        let cell = OnceLock::new();
        let _ = cell.set(store);
        Self(cell)
    }

    fn new_lazy() -> Self {
        Self(OnceLock::new())
    }

    fn bind_once(&self, store: Arc<dyn Store>) {
        let _ = self.0.set(store);
    }

    fn bound(&self) -> Result<&Arc<dyn Store>> {
        self.0
            .get()
            .ok_or_raise(|| IcebergError::new("REST table store is not initialized"))
    }
}

impl Store for LazyRestStore {
    fn root(&self) -> &str {
        self.0.get().map_or("", |s| s.root())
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
    fn get_with_etag(&self, path: &str, limit: usize) -> Result<Option<(Bytes, ETag)>> {
        self.bound()?.get_with_etag(path, limit)
    }
    fn put_if_match(&self, path: &str, b: Vec<u8>, etag: &str) -> Result<ETag> {
        self.bound()?.put_if_match(path, b, etag)
    }
    fn put_if_none_match(&self, path: &str, b: Vec<u8>) -> Result<ETag> {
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
    fn delete_if_match(&self, path: &str, etag: &str) -> Result<()> {
        self.bound()?.delete_if_match(path, etag)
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

struct StorageFallback {
    settings: Map<String, Value>,
    explicit_location: Option<String>,
    s3_endpoint: Option<String>,
    s3_region: Option<String>,
    s3_url_style: S3UrlStyle,
    aws_options: AwsOptions,
}

struct NamespaceBinding {
    namespaces_url: String,
    namespace_url: String,
    levels: Vec<String>,
}

struct RestClientInner {
    client: Client,
    aimd: Arc<S3AimdLimiter>,
    auth: AuthState,
    base: String,
    name: String,
    namespace: Option<NamespaceBinding>,
    storage: Option<StorageFallback>,
}

impl RestClientInner {
    fn table_url(&self) -> String {
        format!("{}/{}", self.base, aws::encode(&self.name))
    }

    fn execute(
        &self,
        build: impl Fn(&Client) -> RequestBuilder,
        pool: PermitPool,
        semantics: RequestSemantics,
        detail: &str,
    ) -> Result<Response> {
        let deadline = self.aimd.deadline();
        let mut attempt = 0usize;
        let mut refreshed_auth = false;
        loop {
            let permit = self.aimd.acquire_with_deadline(pool, semantics, deadline)?;
            let remaining = self.aimd.remaining(deadline);
            if remaining.is_zero() {
                permit.record_timeout();
                return Err(crate::error::failure(AimdError::DeadlineExceeded {
                    pool,
                    semantics,
                    detail: detail.to_owned(),
                }));
            }
            let req =
                match self
                    .auth
                    .apply(&self.client, build(&self.client), remaining, refreshed_auth)
                {
                    Ok(req) => req,
                    Err(err) => {
                        permit.release();
                        return Err(err);
                    }
                };
            let response = match self.client.execute(req) {
                Ok(resp) => resp,
                Err(err) => {
                    if err.is_timeout() || self.aimd.remaining(deadline).is_zero() {
                        permit.record_timeout();
                        return Err(crate::error::transport_failure(
                            AimdError::DeadlineExceeded {
                                pool,
                                semantics,
                                detail: format!("{detail}: {err}"),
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
                                    detail: format!("{detail} retry: {err}"),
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
                            detail: format!("{detail}: {err}"),
                        },
                        err,
                    ));
                }
            };
            let code = response.status().as_u16();
            if code == 401 {
                self.auth.invalidate_oauth_token();
                if !refreshed_auth
                    && self.auth.is_refreshable()
                    && semantics == RequestSemantics::Idempotent
                {
                    drop(response);
                    permit.release();
                    refreshed_auth = true;
                    continue;
                }
            }
            if S3AimdLimiter::is_throttle_status(code) {
                let retry_after = parse_retry_after(&response);
                drop(response);
                let backoff = permit.record_throttle(attempt, retry_after);
                if semantics == RequestSemantics::UnknownOutcome {
                    return Err(crate::error::failure(AimdError::UnknownOutcome {
                        pool,
                        status: Some(code),
                        detail: format!("{detail} throttled with HTTP {code}"),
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
                        detail: format!("{detail} backoff after HTTP {code}"),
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
            if matches!(code, 200 | 204 | 404 | 409) {
                permit.record_success();
            } else {
                permit.release();
            }
            return Ok(response);
        }
    }

    fn load_table_response(&self) -> Result<Option<Value>> {
        let url = self.table_url();
        let detail = format!("catalog GET {url}");
        let vended = self.storage.is_some();
        let r = self.execute(
            |c| {
                let req = c.get(&url).header("Cache-Control", "no-cache");
                if vended {
                    req.header("X-Iceberg-Access-Delegation", "vended-credentials")
                } else {
                    req
                }
            },
            PermitPool::Control,
            RequestSemantics::Idempotent,
            &detail,
        )?;
        let status = r.status();
        if status.as_u16() == 404 {
            return Ok(None);
        }
        ensure!(
            status.as_u16() == 200,
            IcebergError::new(format!("catalog metadata status {status}"))
        );
        let result = catalog_json(r)?;
        ensure!(
            result["metadata"].is_object(),
            IcebergError::new("missing table metadata")
        );
        Ok(Some(result))
    }

    fn ensure_namespace(&self) -> Result<()> {
        let Some(ns) = &self.namespace else {
            return Ok(());
        };
        let get_detail = format!("catalog GET {}", ns.namespace_url);
        let resp = self.execute(
            |c| c.get(&ns.namespace_url),
            PermitPool::Control,
            RequestSemantics::Idempotent,
            &get_detail,
        )?;
        match resp.status().as_u16() {
            200 => return Ok(()),
            404 => {}
            code => bail!(IcebergError::new(format!(
                "catalog namespace check failed: HTTP {code}"
            ))),
        }
        let body = json!({ "namespace": ns.levels });
        let post_detail = format!("catalog POST {}", ns.namespaces_url);
        let created = self.execute(
            |c| c.post(&ns.namespaces_url).json(&body),
            PermitPool::Control,
            RequestSemantics::Idempotent,
            &post_detail,
        )?;
        let code = created.status().as_u16();
        ensure!(
            matches!(code, 200 | 409),
            IcebergError::new(format!("catalog create namespace failed: HTTP {code}"))
        );
        Ok(())
    }

    fn session_from_result(&self, result: &Value) -> Result<(S3Session, S3UrlStyle)> {
        let fallback = self
            .storage
            .as_ref()
            .ok_or_raise(|| IcebergError::new("missing REST storage configuration"))?;
        let vended = vending_config(result);
        let setting = |key: &str| {
            vended
                .and_then(|v| v.get(key))
                .or_else(|| result["config"].get(key))
                .or_else(|| fallback.settings.get(key))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        };
        let endpoint = setting("s3.endpoint")
            .map(str::to_owned)
            .or_else(|| fallback.s3_endpoint.clone());
        let url_style = match setting("s3.path-style-access") {
            Some(v) if v.eq_ignore_ascii_case("true") => S3UrlStyle::Path,
            Some(v) if v.eq_ignore_ascii_case("false") => S3UrlStyle::VirtualHost,
            _ => fallback.s3_url_style,
        };
        if let Some(cfg) = vended
            && let (Some(ak), Some(sk)) = (
                cfg.get("s3.access-key-id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty()),
                cfg.get("s3.secret-access-key")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty()),
            )
        {
            let region = setting("s3.region")
                .or_else(|| setting("client.region"))
                .map(str::to_owned)
                .or_else(|| fallback.s3_region.clone())
                .or_else(|| fallback.aws_options.region.clone())
                .unwrap_or_else(|| "us-east-1".to_owned());
            let mut expiration_ms = None;
            for key in [
                "expiration-time",
                "s3.session-token-expires-at-ms",
                "s3.expiration-time",
                "s3.session-token-expires-at",
            ] {
                if let Some(value) = cfg
                    .get(key)
                    .or_else(|| result.get(key))
                    .filter(|v| !v.is_null())
                {
                    expiration_ms = Some(expiration(
                        &value
                            .as_str()
                            .map_or_else(|| value.to_string(), str::to_owned),
                    )?);
                    break;
                }
            }
            let session_token = cfg
                .get("s3.session-token")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            return Ok((
                S3Session {
                    endpoint,
                    region,
                    credentials: AwsCredentials {
                        access_key_id: ak.to_owned(),
                        secret_access_key: sk.to_owned(),
                        session_token,
                        expiration_ms,
                    },
                },
                url_style,
            ));
        }

        let mut opts = fallback.aws_options.clone();
        if opts.region.is_none() {
            opts.region = setting("s3.region")
                .or_else(|| setting("client.region"))
                .map(str::to_owned)
                .or_else(|| fallback.s3_region.clone());
        }
        let (region, credentials) = opts.resolve()?;
        Ok((
            S3Session {
                endpoint,
                region,
                credentials,
            },
            url_style,
        ))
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

/// Apache Iceberg REST Catalog client.
pub struct RestCatalog {
    retention: Option<crate::Retention>,
    store: Arc<LazyRestStore>,
    inner: Arc<RestClientInner>,
}

impl RestCatalog {
    /// Attach a retention policy to this REST catalog client.
    pub fn governed(mut self, policy: Option<crate::Retention>) -> Self {
        self.retention = policy;
        self
    }

    /// Attach a shared [`S3AimdLimiter`] to this catalog client.
    pub fn with_aimd(mut self, aimd: Arc<S3AimdLimiter>) -> Self {
        let inner = Arc::get_mut(&mut self.inner)
            .expect("with_aimd must be called before sharing RestCatalog");
        inner.aimd = aimd;
        self
    }

    pub fn aimd(&self) -> &Arc<S3AimdLimiter> {
        &self.inner.aimd
    }

    /// Return the resolved namespace tables collection URL.
    pub fn tables_url(&self) -> &str {
        &self.inner.base
    }

    /// Construct a legacy direct-URL REST catalog client where `base` is already
    /// the namespace's tables collection (`.../v1/{prefix/}namespaces/{ns}/tables`).
    pub fn new(store: Arc<dyn Store>, base: String, name: String, token: Option<String>) -> Self {
        let auth = match token.filter(|t| !t.trim().is_empty()) {
            Some(tok) => AuthState::Bearer(tok),
            None => AuthState::None,
        };
        Self {
            retention: None,
            store: Arc::new(LazyRestStore::new_eager(store)),
            inner: Arc::new(RestClientInner {
                client: Client::builder()
                    .redirect(Policy::none())
                    .connect_timeout(REST_CONNECT_TIMEOUT)
                    .build()
                    .expect("REST HTTP client"),
                aimd: Arc::new(S3AimdLimiter::default()),
                auth,
                base: base.trim_end_matches('/').to_owned(),
                name,
                namespace: None,
                storage: None,
            }),
        }
    }

    /// Construct a full Iceberg REST catalog client from a base `uri`, performing
    /// `GET /v1/config` discovery for `prefix` and default storage properties.
    pub fn from_config(config: RestCatalogConfig, aimd: Arc<S3AimdLimiter>) -> Result<Self> {
        let base_uri = config.uri.trim().trim_end_matches('/');
        ensure!(
            base_uri.starts_with("http://") || base_uri.starts_with("https://"),
            IcebergError::new("REST catalog uri must start with http:// or https://")
        );
        let levels: Vec<String> = config
            .namespace
            .trim()
            .split('.')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        ensure!(
            !levels.is_empty(),
            IcebergError::new("REST catalog namespace must not be empty")
        );
        ensure!(
            !config.table.trim().is_empty(),
            IcebergError::new("REST catalog table name must not be empty")
        );

        let client = Client::builder()
            .redirect(Policy::none())
            .connect_timeout(REST_CONNECT_TIMEOUT)
            .build()
            .or_raise(|| IcebergError::new("failed to build REST HTTP client"))?;
        let auth = AuthState::from_config(base_uri, config.auth)?;

        let mut probe_inner = RestClientInner {
            client,
            aimd: aimd.clone(),
            auth,
            base: String::new(),
            name: config.table.clone(),
            namespace: None,
            storage: None,
        };

        let mut config_url = format!("{base_uri}/v1/config");
        if let Some(wh) = config
            .warehouse
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            config_url.push_str("?warehouse=");
            config_url.push_str(&aws::encode(wh));
        }
        let mut settings = Map::new();
        let mut discovered_override_prefix = None;
        let mut discovered_default_prefix = None;
        let cfg_resp = probe_inner.execute(
            |c| c.get(&config_url),
            PermitPool::Control,
            RequestSemantics::Idempotent,
            &format!("catalog GET {config_url}"),
        )?;
        match cfg_resp.status().as_u16() {
            200 => {
                let doc = catalog_json(cfg_resp)?;
                if let Some(defaults) = doc.get("defaults").and_then(Value::as_object) {
                    if let Some(p) = defaults.get("prefix").and_then(Value::as_str) {
                        discovered_default_prefix = Some(p.to_owned());
                    }
                    for (k, v) in defaults {
                        settings.insert(k.clone(), v.clone());
                    }
                }
                if let Some(overrides) = doc.get("overrides").and_then(Value::as_object) {
                    if let Some(p) = overrides.get("prefix").and_then(Value::as_str) {
                        discovered_override_prefix = Some(p.to_owned());
                    }
                    for (k, v) in overrides {
                        settings.insert(k.clone(), v.clone());
                    }
                }
            }
            404 => {}
            code => bail!(IcebergError::new(format!(
                "REST catalog /v1/config failed: HTTP {code}"
            ))),
        }

        let effective_prefix = discovered_override_prefix
            .or(config.prefix)
            .or(discovered_default_prefix)
            .map(|p| p.trim().trim_matches('/').to_owned())
            .filter(|p| !p.is_empty());

        let namespaces_url = match effective_prefix.as_deref() {
            Some(prefix) => format!("{base_uri}/v1/{prefix}/namespaces"),
            None => format!("{base_uri}/v1/namespaces"),
        };
        let encoded_ns = levels
            .iter()
            .map(|seg| aws::encode(seg))
            .collect::<Vec<_>>()
            .join("%1F");
        let namespace_url = format!("{namespaces_url}/{encoded_ns}");
        let tables_url = format!("{namespace_url}/tables");

        probe_inner.base = tables_url;
        probe_inner.namespace = Some(NamespaceBinding {
            namespaces_url,
            namespace_url,
            levels,
        });
        probe_inner.storage = Some(StorageFallback {
            settings,
            explicit_location: config
                .location
                .map(|l| l.trim().trim_end_matches('/').to_owned())
                .filter(|l| !l.is_empty()),
            s3_endpoint: config.s3_endpoint,
            s3_region: config.s3_region,
            s3_url_style: config.s3_url_style,
            aws_options: config.aws_options,
        });

        let inner = Arc::new(probe_inner);
        let store = Arc::new(LazyRestStore::new_lazy());

        // If an explicit local file:// location was supplied, bind the local store eagerly.
        if let Some(loc) = inner
            .storage
            .as_ref()
            .and_then(|s| s.explicit_location.as_deref())
            && let Some(path) = loc.strip_prefix("file://")
        {
            store.bind_once(Arc::new(LocalStore::new(Path::new(path))?));
        }

        Ok(Self {
            retention: None,
            store,
            inner,
        })
    }

    fn bind_store_from_result(&self, result: &Value) -> Result<()> {
        if self.store.0.get().is_some() || self.inner.storage.is_none() {
            return Ok(());
        }
        let location = result["metadata"]["location"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_raise(|| IcebergError::new("REST table metadata missing location"))?;
        let store: Arc<dyn Store> = if let Some(path) = location.strip_prefix("file://") {
            Arc::new(LocalStore::new(Path::new(path))?)
        } else {
            let (session, url_style) = self.inner.session_from_result(result)?;
            let inner = self.inner.clone();
            let has_vended = vending_config(result).is_some();
            let s3 = S3Store::with_refresh(location, session, move || {
                if has_vended {
                    let loaded = inner
                        .load_table_response()?
                        .ok_or_raise(|| IcebergError::new("table disappeared during refresh"))?;
                    Ok(inner.session_from_result(&loaded)?.0)
                } else {
                    Ok(inner.session_from_result(&Value::Null)?.0)
                }
            })?
            .with_url_style(url_style)
            .with_aimd(self.inner.aimd.clone())
            .with_aimd_managed_refresh();
            Arc::new(s3)
        };
        self.store.bind_once(store);
        Ok(())
    }

    fn send_create(&self, payload: &Value) -> Result<Value> {
        let detail = format!("catalog POST {}", self.inner.base);
        let vended = self.inner.storage.is_some();
        let response = self.inner.execute(
            |c| {
                let req = c.post(&self.inner.base).json(payload);
                if vended {
                    req.header("X-Iceberg-Access-Delegation", "vended-credentials")
                } else {
                    req
                }
            },
            PermitPool::Control,
            RequestSemantics::UnknownOutcome,
            &detail,
        )?;
        let status = response.status();
        ensure!(
            status.as_u16() == 200,
            IcebergError::new(format!("catalog request failed: {status}"))
        );
        catalog_json(response)
    }

    fn load_metadata(&self) -> Result<(Value, Option<String>)> {
        let Some(mut result) = self.inner.load_table_response()? else {
            return Ok((Value::Null, None));
        };
        self.bind_store_from_result(&result)?;
        let location = result["metadata-location"].as_str().map(str::to_owned);
        Ok((result["metadata"].take(), location))
    }
}

impl IcebergCatalog for RestCatalog {
    fn retention(&self) -> Option<crate::Retention> {
        self.retention
    }

    fn store(&self) -> Arc<dyn Store> {
        self.store.clone()
    }

    fn load(&self) -> Result<Option<State>> {
        let meta = self.metadata()?;
        self.acquire(current(&meta))?;
        load_state(self.store.as_ref(), &meta)
    }

    fn historical(&self, id: u64) -> Result<Option<State>> {
        self.acquire(id)?;
        historical(self.store.as_ref(), &self.metadata()?, id)
    }

    fn metadata(&self) -> Result<Value> {
        Ok(self.load_metadata()?.0)
    }

    fn metadata_with_location(&self) -> Result<(Value, Option<String>)> {
        self.load_metadata()
    }

    fn prepare(&self, s: &State) -> Result<()> {
        self.inner.ensure_namespace()?;
        let meta = self.metadata()?;
        if meta.is_null() {
            let payload = if let Some(storage) = &self.inner.storage {
                if let Some(loc) = &storage.explicit_location {
                    rest_create_table_payload(&self.inner.name, loc, s)
                } else {
                    json!({
                        "name": self.inner.name,
                        "schema": s.schema,
                        "properties": initial_table_properties(s.version),
                    })
                }
            } else {
                rest_create_table_payload(&self.inner.name, self.store.root(), s)
            };
            let created = self.send_create(&payload)?;
            self.bind_store_from_result(&created)?;
        } else {
            check_postberg_ownership(&self.inner.name, &meta)?;
        }
        Ok(())
    }

    fn submit(&self, body: &Value) -> Result<()> {
        let url = self.inner.table_url();
        let detail = format!("catalog POST {url}");
        let response = self.inner.execute(
            |c| c.post(&url).json(body),
            PermitPool::Control,
            RequestSemantics::UnknownOutcome,
            &detail,
        )?;
        submitted(response, body)
    }
}
