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

//! `Goosefile.toml` workspace binding powered by the shared `goose-iceberg-workspace`
//! specification crate (with `include`, `profiles`, `remove = true`, `auth = "none"`,
//! `iceberg`, and `iceberg_rest` catalog bindings).

use goose_iceberg_workspace::AuthSpec;
use goose_iceberg_workspace::CatalogSpec;
use goose_iceberg_workspace::SecretValue;
use goose_iceberg_workspace::WorkspaceSpec;
use goose_iceberg_workspace::discover_in_dir;
use goose_iceberg_workspace::load_from_path;
use postberg_iceberg::AwsCredentials;
use postberg_iceberg::RestAuth;
use postberg_iceberg::S3UrlStyle;

use super::*;

fn resolve_secret(secret: &SecretValue, auth_name: &str) -> Result<String> {
    let value = secret
        .resolve(auth_name)
        .map_err(|err| failure(CliError::new(err.to_string())))?;
    ensure!(!value.is_empty(), CliError::new("empty credential"));
    Ok(value)
}

fn parse_url_style(raw: Option<&str>) -> Result<S3UrlStyle> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        None | Some("auto") => Ok(S3UrlStyle::Auto),
        Some("path") => Ok(S3UrlStyle::Path),
        Some("virtual_host" | "virtual-host" | "vhost") => Ok(S3UrlStyle::VirtualHost),
        Some(other) => bail!(CliError::new(format!(
            "unsupported workspace S3 url_style `{other}`"
        ))),
    }
}

fn apply_aws_auth(
    dest: &mut RawDestination,
    auth_name: &str,
    auth: &AuthSpec,
) -> Result<Option<AwsCredentials>> {
    match auth {
        AuthSpec::AwsChain {
            profile,
            region,
            endpoint,
            ..
        } => {
            if dest.aws_profile.is_none() {
                dest.aws_profile = profile.clone();
            }
            if dest.region.is_none() {
                dest.region = region.clone();
            }
            if dest.endpoint.is_none() {
                dest.endpoint = endpoint.clone();
            }
            Ok(None)
        }
        AuthSpec::S3 {
            region,
            endpoint,
            url_style,
            access_key_id,
            secret_access_key,
            session_token,
            ..
        } => {
            if dest.region.is_none() {
                dest.region = region.clone();
            }
            if dest.endpoint.is_none() {
                dest.endpoint = endpoint.clone();
            }
            if dest.s3_url_style.is_none() {
                dest.s3_url_style = Some(parse_url_style(url_style.as_deref())?);
            }
            Ok(Some(AwsCredentials {
                access_key_id: resolve_secret(access_key_id, auth_name)?,
                secret_access_key: resolve_secret(secret_access_key, auth_name)?,
                session_token: session_token
                    .as_ref()
                    .map(|s| resolve_secret(s, auth_name))
                    .transpose()?,
                expiration_ms: None,
            }))
        }
        other => bail!(CliError::new(format!(
            "unsupported workspace auth type `{}` for S3 storage",
            other.kind()
        ))),
    }
}

fn find_scoped_s3_auth<'a>(
    ws: &'a WorkspaceSpec,
    candidates: &[Option<&str>],
) -> Option<(&'a str, &'a AuthSpec)> {
    let normalized_targets: Vec<String> = candidates
        .iter()
        .flatten()
        .filter_map(|raw| {
            let trimmed = raw.trim();
            if let Some(rest) = trimmed.strip_prefix("s3a://") {
                Some(format!("s3://{rest}"))
            } else if trimmed.starts_with("s3://") {
                Some(trimmed.to_owned())
            } else {
                None
            }
        })
        .collect();
    if normalized_targets.is_empty() {
        return None;
    }
    let mut best: Option<(usize, &'a str, &'a AuthSpec)> = None;
    for (name, auth) in &ws.auth {
        if !matches!(auth, AuthSpec::S3 { .. } | AuthSpec::AwsChain { .. }) {
            continue;
        }
        if !ws.is_auth_active(name, auth) {
            continue;
        }
        let Some(scope) = auth.scope().map(str::trim).filter(|s| !s.is_empty()) else {
            continue;
        };
        let norm_scope = scope
            .strip_prefix("s3a://")
            .map(|r| format!("s3://{r}"))
            .unwrap_or_else(|| scope.to_owned());
        let scope_prefix = norm_scope.trim_end_matches('/');
        for target in &normalized_targets {
            let matches = target == scope_prefix
                || target.starts_with(&format!("{scope_prefix}/"))
                || target.starts_with(&norm_scope);
            if matches && best.is_none_or(|(len, _, _)| scope_prefix.len() > len) {
                best = Some((scope_prefix.len(), name.as_str(), auth));
            }
        }
    }
    best.map(|(_, name, auth)| (name, auth))
}

pub(super) fn bind(
    dest: &mut RawDestination,
    base: &Path,
    workspace: Option<&Path>,
    profile: Option<&str>,
) -> Result<Option<AwsCredentials>> {
    let Some(name) = dest.catalog.take() else {
        ensure!(
            dest.workspace.is_none() && dest.profile.is_none(),
            CliError::new("workspace requires destination.catalog")
        );
        return Ok(None);
    };
    ensure!(
        dest.kind.is_none()
            && dest.warehouse.is_none()
            && dest.uri.is_none()
            && dest.prefix.is_none()
            && dest.tables_url.is_none()
            && dest.endpoint.is_none()
            && dest.region.is_none()
            && dest.aws_profile.is_none(),
        CliError::new("catalog binding conflicts with direct destination settings")
    );
    let raw_file = match workspace {
        Some(path) => path.to_path_buf(),
        None => base.join(
            dest.workspace
                .as_deref()
                .ok_or_raise(|| CliError::new("missing workspace"))?,
        ),
    };
    let file = if raw_file.is_dir() {
        discover_in_dir(&raw_file)
            .map_err(|err| failure(CliError::new(err.to_string())))?
            .ok_or_raise(|| {
                CliError::new(format!(
                    "no Goosefile.toml or Goosefile found in `{}`",
                    raw_file.display()
                ))
            })?
    } else {
        raw_file
    };
    let parent = file
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let selected_profile = profile
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .or_else(|| {
            dest.profile
                .as_deref()
                .map(str::trim)
                .filter(|p| !p.is_empty())
        });
    let ws = load_from_path(&file, selected_profile)
        .map_err(|err| failure(CliError::new(err.to_string())))?;
    let catalog = ws
        .catalogs
        .get(&name)
        .ok_or_raise(|| CliError::new(format!("unknown workspace catalog `{name}`")))?;

    match catalog {
        CatalogSpec::Iceberg { uri, auth, .. } => {
            dest.kind = Some(DestinationKind::IcebergS3);
            dest.warehouse = Some(resolve_uri(uri, parent)?);
            let Some(auth_key) = auth.as_deref().filter(|a| *a != "none") else {
                return Ok(None);
            };
            let auth_spec = ws
                .auth
                .get(auth_key)
                .ok_or_raise(|| CliError::new(format!("unknown workspace auth `{auth_key}`")))?;
            apply_aws_auth(dest, auth_key, auth_spec)
        }
        CatalogSpec::IcebergRest {
            uri,
            warehouse,
            prefix,
            auth,
            sigv4_region,
            sigv4_service,
            ..
        } => {
            dest.kind = Some(DestinationKind::Rest);
            dest.uri = Some(uri.clone());
            dest.warehouse = warehouse.clone();
            dest.prefix = prefix.clone();
            dest.sigv4_region = sigv4_region.clone();
            dest.sigv4_service = sigv4_service.clone();

            let mut creds = None;
            if let Some(auth_key) = auth.as_deref().filter(|a| *a != "none") {
                let auth_spec = ws.auth.get(auth_key).ok_or_raise(|| {
                    CliError::new(format!("unknown workspace auth `{auth_key}`"))
                })?;
                match auth_spec {
                    AuthSpec::Bearer { token } => {
                        dest.rest_auth = Some(RestAuth::Bearer(resolve_secret(token, auth_key)?));
                    }
                    AuthSpec::OAuth2 {
                        token_url,
                        client_id,
                        client_secret,
                        audience,
                        scope,
                    } => {
                        let url = token_url.trim();
                        dest.rest_auth = Some(RestAuth::Oauth2 {
                            token_url: (!url.is_empty()).then(|| url.to_owned()),
                            client_id: resolve_secret(client_id, auth_key)?,
                            client_secret: resolve_secret(client_secret, auth_key)?,
                            scope: scope.clone(),
                            audience: audience.clone(),
                        });
                    }
                    AuthSpec::S3 { .. } | AuthSpec::AwsChain { .. } => {
                        creds = apply_aws_auth(dest, auth_key, auth_spec)?;
                        if dest.sigv4_region.is_none() && dest.sigv4_service.is_some() {
                            dest.sigv4_region = dest.region.clone();
                        }
                    }
                    other => bail!(CliError::new(format!(
                        "unsupported workspace auth type `{}` for iceberg_rest catalog",
                        other.kind()
                    ))),
                }
            }

            if creds.is_none()
                && dest.aws_profile.is_none()
                && let Some((scoped_name, scoped_auth)) = find_scoped_s3_auth(
                    &ws,
                    &[
                        dest.location.as_deref(),
                        dest.checkpoint_location.as_deref(),
                        dest.warehouse.as_deref(),
                    ],
                )
            {
                creds = apply_aws_auth(dest, scoped_name, scoped_auth)?;
            }
            Ok(creds)
        }
        other => bail!(CliError::new(format!(
            "unsupported workspace catalog type `{}`",
            other.kind()
        ))),
    }
}
