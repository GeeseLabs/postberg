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
use std::env;
use std::fs;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use exn::OptionExt;
use exn::ResultExt;
use exn::bail;
use exn::ensure;
use jiff::Timestamp;
use reqwest::Url;
use reqwest::blocking::Client;
use reqwest::redirect::Policy;
use serde::Deserialize;

use crate::IcebergError;
use crate::Result;

#[derive(Clone)]
pub struct AwsCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
    pub expiration_ms: Option<i64>,
}

impl AwsCredentials {
    pub(crate) fn expiring(&self) -> bool {
        self.expiration_ms
            .is_some_and(|ms| ms <= Timestamp::now().as_millisecond() + 60_000)
    }
}

pub(crate) fn expiration(value: &str) -> Result<i64> {
    if let Ok(t) = value.parse::<i64>() {
        return Ok(if t < 10_000_000_000 {
            t.saturating_mul(1000)
        } else {
            t
        });
    }
    Ok(value
        .parse::<Timestamp>()
        .or_raise(|| IcebergError::new("invalid expiration timestamp"))?
        .as_millisecond())
}

#[derive(Clone, Default)]
pub struct AwsOptions {
    pub region: Option<String>,
    pub profile: Option<String>,
    pub credentials: Option<AwsCredentials>,
}

fn var(name: &str) -> Option<String> {
    env::var(name).ok().filter(|s| !s.is_empty())
}

fn file_path(key: &str, file: &str) -> Option<PathBuf> {
    env::var_os(key)
        .map(PathBuf::from)
        .or_else(|| env::home_dir().map(|dir| dir.join(".aws").join(file)))
}

fn section(path: Option<&Path>, name: &str) -> Result<HashMap<String, String>> {
    let mut values = HashMap::new();
    let Some(path) = path else { return Ok(values) };
    let data = match fs::read_to_string(path) {
        Ok(data) => data,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(values),
        Err(e) => {
            return Err(e).or_raise(|| IcebergError::new(format!("reading {}", path.display())));
        }
    };
    let mut selected = false;
    for line in data.lines().map(str::trim) {
        if line.starts_with('[') {
            selected = line
                .strip_suffix(']')
                .is_some_and(|s| s[1..].trim() == name);
        } else if selected
            && !line.starts_with(['#', ';'])
            && let Some((k, v)) = line.split_once('=')
        {
            values.insert(k.trim().to_ascii_lowercase(), v.trim().into());
        }
    }
    Ok(values)
}

fn keys(
    id: Option<String>,
    secret: Option<String>,
    token: Option<String>,
) -> Result<Option<AwsCredentials>> {
    match (id, secret) {
        (None, None) => Ok(None),
        (Some(access_key_id), Some(secret_access_key))
            if !access_key_id.is_empty() && !secret_access_key.is_empty() =>
        {
            Ok(Some(AwsCredentials {
                access_key_id,
                secret_access_key,
                session_token: token,
                expiration_ms: None,
            }))
        }
        _ => bail!(IcebergError::new("incomplete AWS access key pair")),
    }
}

fn profile(
    name: &str,
    config: Option<&Path>,
    credentials: Option<&Path>,
    need_keys: bool,
) -> Result<(Option<String>, Option<AwsCredentials>)> {
    let section_name = if name == "default" {
        name.to_string()
    } else {
        format!("profile {name}")
    };
    let mut cfg = section(config, &section_name)?;
    let mut creds = section(credentials, name)?;
    let region = creds.remove("region").or_else(|| cfg.remove("region"));
    if !need_keys {
        return Ok((region, None));
    }
    let source =
        if creds.contains_key("aws_access_key_id") || creds.contains_key("aws_secret_access_key") {
            &mut creds
        } else {
            &mut cfg
        };
    Ok((
        region,
        keys(
            source.remove("aws_access_key_id"),
            source.remove("aws_secret_access_key"),
            source.remove("aws_session_token"),
        )?,
    ))
}

impl AwsOptions {
    pub fn resolve(&self) -> Result<(String, AwsCredentials)> {
        let mut region = self
            .region
            .clone()
            .or_else(|| var("AWS_REGION"))
            .or_else(|| var("AWS_DEFAULT_REGION"));
        let mut credentials = match &self.credentials {
            Some(c) => Some(c.clone()),
            None => keys(
                var("AWS_ACCESS_KEY_ID"),
                var("AWS_SECRET_ACCESS_KEY"),
                var("AWS_SESSION_TOKEN"),
            )?,
        };
        if region.is_none() || credentials.is_none() {
            let name = self
                .profile
                .clone()
                .or_else(|| var("AWS_PROFILE"))
                .unwrap_or_else(|| "default".into());
            let (r, c) = profile(
                &name,
                file_path("AWS_CONFIG_FILE", "config").as_deref(),
                file_path("AWS_SHARED_CREDENTIALS_FILE", "credentials").as_deref(),
                credentials.is_none(),
            )?;
            region = region.or(r);
            credentials = credentials.or(c);
        }
        let credentials = match credentials {
            Some(c) => c,
            None => metadata_credentials().or_raise(|| {
                IcebergError::new(
                    "no AWS credentials in environment or profile, metadata lookup failed",
                )
            })?,
        };
        Ok((region.unwrap_or_else(|| "us-east-1".into()), credentials))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Role {
    access_key_id: String,
    secret_access_key: String,
    token: String,
    expiration: String,
}

fn metadata_credentials() -> Result<AwsCredentials> {
    let client = Client::builder()
        .no_proxy()
        .redirect(Policy::none())
        .timeout(Duration::from_secs(2))
        .build()
        .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))?;
    let container = var("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
        .map(|path| {
            format!(
                "http://169.254.170.2/{path}",
                path = path.trim_start_matches('/')
            )
        })
        .or_else(|| var("AWS_CONTAINER_CREDENTIALS_FULL_URI"));
    let request = if let Some(uri) = container {
        let url = Url::parse(&uri).or_raise(|| IcebergError::new("invalid URL"))?;
        ensure!(
            url.scheme() == "https"
                || (url.scheme() == "http"
                    && matches!(
                        url.host_str(),
                        Some(
                            "localhost"
                                | "127.0.0.1"
                                | "[::1]"
                                | "169.254.170.2"
                                | "169.254.170.23"
                                | "[fd00:ec2::23]"
                        )
                    )),
            IcebergError::new("unsupported container metadata endpoint")
        );
        let mut req = client.get(url);
        let token = match var("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE") {
            Some(path) => Some(
                fs::read_to_string(path).or_raise(|| IcebergError::new("Iceberg I/O failed"))?,
            ),
            None => var("AWS_CONTAINER_AUTHORIZATION_TOKEN"),
        };
        if let Some(token) = token {
            req = req.header("Authorization", token.trim());
        }
        req
    } else {
        ensure!(
            !var("AWS_EC2_METADATA_DISABLED").is_some_and(|v| v.eq_ignore_ascii_case("true")),
            IcebergError::new("IMDS disabled")
        );
        let host = var("AWS_EC2_METADATA_SERVICE_ENDPOINT")
            .unwrap_or_else(|| "http://169.254.169.254".into());
        let base = format!("{}/latest", host.trim_end_matches('/'));
        let token = client
            .put(format!("{base}/api/token"))
            .header("X-aws-ec2-metadata-token-ttl-seconds", "21600")
            .send()
            .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))?
            .error_for_status()
            .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))?
            .text()
            .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))?;
        let roles = format!("{base}/meta-data/iam/security-credentials/");
        let get = |uri| client.get(uri).header("X-aws-ec2-metadata-token", &token);
        let list = get(roles.clone())
            .send()
            .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))?
            .error_for_status()
            .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))?
            .text()
            .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))?;
        let role = list
            .lines()
            .next()
            .ok_or_raise(|| IcebergError::new("no EC2 role"))?;
        get(format!("{roles}{}", crate::aws::encode(role.trim())))
    };
    let role: Role = request
        .send()
        .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))?
        .error_for_status()
        .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))?
        .json()
        .or_raise(|| IcebergError::new("Iceberg HTTP request failed"))?;
    Ok(AwsCredentials {
        access_key_id: role.access_key_id,
        secret_access_key: role.secret_access_key,
        session_token: Some(role.token),
        expiration_ms: Some(expiration(&role.expiration)?),
    })
}

#[test]
fn shared_profile_files() -> Result<()> {
    let dir = tempfile::tempdir().or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    let cfg = dir.path().join("config");
    let keys = dir.path().join("credentials");
    fs::write(
        &cfg,
        "[default]\nregion = us-east-1\n[profile test]\nregion = eu-west-1\naws_access_key_id=shadowed\n",
    ).or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    fs::write(
        &keys,
        "[default]\naws_access_key_id=other\naws_secret_access_key=other\n[test]\n# key=value\n aws_access_key_id = user\naws_secret_access_key = abc+=\naws_session_token=xyz==\n[another]\naws_session_token=bad",
    ).or_raise(|| IcebergError::new("Iceberg I/O failed"))?;
    let (region, c) = profile("test", Some(&cfg), Some(&keys), true)?;
    let c = c.unwrap();
    assert_eq!(region.unwrap(), "eu-west-1");
    assert_eq!(c.access_key_id, "user");
    assert_eq!(c.secret_access_key, "abc+=");
    assert_eq!(c.session_token.unwrap(), "xyz==");
    Ok(())
}

#[test]
fn rfc3339_expiration_milliseconds() -> Result<()> {
    assert_eq!(expiration("1970-01-01T00:00:01.234567Z")?, 1234);
    assert_eq!(expiration("1970-01-01T08:00:01.234+08:00")?, 1234);
    assert_eq!(expiration("1969-12-31T18:30:00-05:30")?, 0);
    assert!(expiration("not-a-timestamp").is_err());
    Ok(())
}
