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

use postberg_iceberg::AwsCredentials;

use super::*;

#[derive(Deserialize, Default)]
struct Workspace {
    #[serde(default)]
    catalogs: BTreeMap<String, toml::Table>,
    #[serde(default)]
    auth: BTreeMap<String, toml::Table>,
    #[serde(default)]
    profiles: BTreeMap<String, Overlay>,
}
#[derive(Deserialize)]
struct Overlay {
    #[serde(default)]
    catalogs: BTreeMap<String, toml::Table>,
}
#[derive(Deserialize)]
struct Catalog {
    #[serde(rename = "type")]
    kind: DestinationKind,
    uri: String,
    auth: Option<String>,
}
#[derive(Deserialize)]
struct Auth {
    #[serde(rename = "type")]
    kind: String,
    region: Option<String>,
    endpoint: Option<String>,
    profile: Option<String>,
    access_key_id: Option<Secret>,
    secret_access_key: Option<Secret>,
    session_token: Option<Secret>,
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Secret {
    Env(String),
    File(PathBuf),
    Literal(String),
}
impl Secret {
    fn resolve(self, base: &Path) -> Result<String> {
        let value = match self {
            Self::Env(key) => std::env::var(key)
                .or_raise(|| CliError::new("missing credential environment variable"))?,
            Self::File(path) => fs::read_to_string(base.join(path))
                .or_raise(|| CliError::new("cannot read credential file"))?
                .trim_end()
                .to_owned(),
            Self::Literal(value) => value,
        };
        ensure!(!value.is_empty(), CliError::new("empty credential"));
        Ok(value)
    }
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
            && dest.endpoint.is_none()
            && dest.region.is_none()
            && dest.aws_profile.is_none(),
        CliError::new("catalog binding conflicts with direct destination settings")
    );
    let file = match workspace {
        Some(path) => path.to_path_buf(),
        None => base.join(
            dest.workspace
                .as_deref()
                .ok_or_raise(|| CliError::new("missing workspace"))?,
        ),
    };
    let parent = file
        .parent()
        .ok_or_raise(|| CliError::new("invalid workspace path"))?;
    let content = fs::read_to_string(&file).or_raise(|| CliError::new("cannot read workspace"))?;
    // A parse error may include a line containing literal credentials.
    let mut ws: Workspace =
        toml::from_str(&content).map_err(|_| failure(CliError::new("invalid workspace TOML")))?;
    let mut fields = ws
        .catalogs
        .remove(&name)
        .ok_or_raise(|| CliError::new("unknown workspace catalog"))?;
    if let Some(selected) = profile.or(dest.profile.as_deref()) {
        let mut overlay = ws
            .profiles
            .remove(selected)
            .ok_or_raise(|| CliError::new("unknown workspace profile"))?;
        if let Some(extra) = overlay.catalogs.remove(&name) {
            fields.extend(extra);
        }
    }
    let catalog: Catalog = fields
        .try_into()
        .map_err(|_| failure(CliError::new("invalid workspace catalog")))?;
    dest.kind = Some(catalog.kind);
    dest.warehouse = Some(match catalog.kind {
        DestinationKind::IcebergS3 => resolve_uri(&catalog.uri, parent)?,
        DestinationKind::Rest => catalog.uri,
        _ => bail!(CliError::new("unsupported workspace catalog type")),
    });
    let Some(key) = catalog.auth else {
        return Ok(None);
    };
    let auth: Auth = ws
        .auth
        .remove(&key)
        .ok_or_raise(|| CliError::new("unknown workspace auth"))?
        .try_into()
        .map_err(|_| failure(CliError::new("invalid workspace auth")))?;
    dest.endpoint = auth.endpoint;
    dest.region = auth.region;
    match auth.kind.as_str() {
        "aws_chain" => {
            dest.aws_profile = auth.profile;
            Ok(None)
        }
        "s3" => Ok(Some(AwsCredentials {
            access_key_id: auth
                .access_key_id
                .ok_or_raise(|| CliError::new("missing access_key_id"))?
                .resolve(parent)?,
            secret_access_key: auth
                .secret_access_key
                .ok_or_raise(|| CliError::new("missing secret_access_key"))?
                .resolve(parent)?,
            session_token: auth.session_token.map(|s| s.resolve(parent)).transpose()?,
            expiration_ms: None,
        })),
        _ => bail!(CliError::new("unsupported workspace auth type")),
    }
}
