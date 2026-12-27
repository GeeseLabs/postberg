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

//! Declarative 3-section Postberg configuration (`[source]`, `[destination]`, `[scratch]`, plus
//! `[advanced]`) with full backwards compatibility for legacy flat TOML files.

mod workspace;
use std::fs;
use std::net::SocketAddr;
use std::path::Path;
use std::path::PathBuf;

use exn::OptionExt;
use exn::ResultExt;
use exn::bail;
use exn::ensure;
use postberg_engine::admission::SpoolLimits;
use postberg_iceberg::Retention;
use postberg_index::IndexBudget;
use postberg_pg::Source;
use postberg_pg::SslMode;
use serde::Deserialize;
use serde::Deserializer;

use crate::error::CliError;
use crate::error::Result;
use crate::error::failure;
use crate::error::from_exn;

/// Default read-only HTTP metrics and health endpoint bind address.
pub const DEFAULT_METRICS_ADDR: &str = "127.0.0.1:9108";

/// Default interval between periodic online GC sweeps in `postberg run` (60 seconds).
pub const DEFAULT_ONLINE_GC_INTERVAL_MS: u64 = 60_000;

const DEFAULT_PG_PORT: u16 = 5432;
const DEFAULT_PG_NAMESPACE: &str = "public";

/// Destination catalog backend selected by `[destination]`, `[remote]`, `[s3_tables]`, or
/// `[iceberg_s3]`.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
pub enum DestinationKind {
    #[serde(rename = "local")]
    Local,
    #[serde(rename = "rest", alias = "iceberg_rest", alias = "iceberg-rest")]
    Rest,
    #[serde(rename = "s3-tables", alias = "s3_tables")]
    S3Tables,
    #[serde(
        rename = "iceberg-s3",
        alias = "iceberg",
        alias = "iceberg_s3",
        alias = "s3-cas",
        alias = "s3_cas"
    )]
    IcebergS3,
}

impl DestinationKind {
    /// Canonical kebab-case name used in configuration files and CLI flags.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Rest => "rest",
            Self::S3Tables => "s3-tables",
            Self::IcebergS3 => "iceberg-s3",
        }
    }
}

/// Serverless S3-CAS Iceberg catalog (`iceberg-s3`) destination configuration.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct IcebergS3 {
    pub warehouse: String,
    pub namespace: Option<String>,
    pub table: Option<String>,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub aws_profile: Option<String>,
    pub target_ref: Option<String>,
    #[serde(default)]
    pub s3_url_style: postberg_iceberg::S3UrlStyle,
}

/// REST catalog + S3 object-store destination configuration.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Remote {
    pub target_ref: Option<String>,
    #[serde(default)]
    pub tables_url: String,
    #[serde(default)]
    pub uri: Option<String>,
    #[serde(default)]
    pub warehouse: Option<String>,
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default)]
    pub namespace: Option<String>,
    pub table: Option<String>,
    #[serde(default)]
    pub location: String,
    #[serde(default)]
    pub endpoint: String,
    #[serde(default)]
    pub region: String,
    #[serde(default)]
    pub s3_url_style: postberg_iceberg::S3UrlStyle,
    #[serde(default)]
    pub sigv4_region: Option<String>,
    #[serde(default)]
    pub sigv4_service: Option<String>,
}

/// AWS S3 Tables destination configuration.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct S3Tables {
    pub managed_compaction: Option<bool>,
    pub target_ref: Option<String>,
    pub table_bucket_arn: String,
    pub region: Option<String>,
    pub namespace: String,
    pub table: Option<String>,
    pub endpoint: Option<String>,
    pub signing_service: Option<String>,
    pub aws_profile: Option<String>,
    pub iceberg_version: Option<u8>,
}

impl S3Tables {
    /// Return the AWS region used for the protected checkpoint bucket.
    pub fn checkpoint_region(&self) -> Result<String> {
        Ok(self
            .region
            .as_deref()
            .unwrap_or(postberg_iceberg::bucket_region(&self.table_bucket_arn).map_err(from_exn)?)
            .to_owned())
    }
}

/// Canonical normalized Postberg configuration used by the CLI and runtime.
#[derive(Clone)]
pub struct Config {
    pub credentials: Option<postberg_iceberg::AwsCredentials>,
    pub rest_profile: Option<String>,
    pub rest_auth: Option<postberg_iceberg::RestAuth>,
    pub directory: PathBuf,
    pub spool_dir: Option<PathBuf>,
    pub process_credit_bytes: Option<usize>,
    pub tx_spool_threshold_bytes: Option<usize>,
    pub max_wire_frame_bytes: Option<u32>,
    pub checkpoint_location: Option<String>,
    pub writer_epoch: Option<u64>,
    pub writer_epoch_override: bool,
    pub auto_bump_epoch: Option<bool>,
    pub drained_sweep: Option<String>,
    pub source: Option<Source>,
    pub iceberg_version: Option<u8>,
    pub remote: Option<Remote>,
    pub s3_tables: Option<S3Tables>,
    pub iceberg_s3: Option<IcebergS3>,
    pub flush_interval_ms: Option<u64>,
    pub flush_max_events: Option<usize>,
    pub compaction_file_threshold: Option<usize>,
    pub compaction_memory_bytes: Option<usize>,
    pub trust_external_replacements: Option<bool>,
    pub retention: Option<Retention>,
    pub online_gc: Option<bool>,
    pub gc_interval_ms: Option<u64>,
    pub spool_max_bytes: Option<u64>,
    pub spool_max_xids: Option<usize>,
    pub spool_max_fds: Option<u64>,
    pub spool_reserve_bytes: Option<u64>,
    pub spool_reserve_inodes: Option<u64>,
    pub allow_tmp_spool: Option<bool>,
    pub index_cache_bytes: Option<u64>,
    pub index_write_buffer_bytes: Option<u64>,
    pub heartbeat_interval_ms: Option<u64>,
    pub heartbeat_write_timeout_ms: Option<u64>,
    pub wal_elevated_tte_secs: Option<u64>,
    pub wal_critical_tte_secs: Option<u64>,
    pub db_free_storage_bytes: Option<u64>,
    pub max_no_progress_replays: Option<u32>,
    pub metrics_addr: Option<String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            credentials: None,
            rest_profile: None,
            rest_auth: None,
            directory: PathBuf::new(),
            spool_dir: None,
            process_credit_bytes: None,
            tx_spool_threshold_bytes: None,
            max_wire_frame_bytes: None,
            checkpoint_location: None,
            writer_epoch: None,
            writer_epoch_override: false,
            auto_bump_epoch: None,
            drained_sweep: None,
            source: None,
            iceberg_version: None,
            remote: None,
            s3_tables: None,
            iceberg_s3: None,
            flush_interval_ms: None,
            flush_max_events: None,
            compaction_file_threshold: None,
            compaction_memory_bytes: None,
            trust_external_replacements: None,
            retention: None,
            online_gc: None,
            gc_interval_ms: None,
            spool_max_bytes: None,
            spool_max_xids: None,
            spool_max_fds: None,
            spool_reserve_bytes: None,
            spool_reserve_inodes: None,
            allow_tmp_spool: None,
            index_cache_bytes: None,
            index_write_buffer_bytes: None,
            heartbeat_interval_ms: None,
            heartbeat_write_timeout_ms: None,
            wal_elevated_tte_secs: None,
            wal_critical_tte_secs: None,
            db_free_storage_bytes: None,
            max_no_progress_replays: None,
            metrics_addr: Some(DEFAULT_METRICS_ADDR.to_owned()),
        }
    }
}

impl<'de> Deserialize<'de> for Config {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = RawConfig::deserialize(deserializer)?;
        raw.normalize().map_err(serde::de::Error::custom)
    }
}

impl Config {
    /// Parse a TOML string in either the 3-section declarative format or legacy flat format.
    #[cfg(test)]
    pub fn parse_str(input: &str) -> Result<Self> {
        let raw: RawConfig = toml::from_str(input).map_err(failure)?;
        raw.normalize()
    }

    /// Read and parse a Postberg configuration file from disk.
    #[cfg(test)]
    pub fn from_file(path: &Path) -> Result<Self> {
        Self::from_file_with(path, None, None)
    }
    pub fn from_file_with(
        path: &Path,
        workspace: Option<&Path>,
        profile: Option<&str>,
    ) -> Result<Self> {
        let content = fs::read_to_string(path).or_raise(|| {
            CliError::new(format!("failed to read config file `{}`", path.display()))
        })?;
        toml::from_str::<RawConfig>(&content)
            .map_err(failure)?
            .normalize_at(path.parent().unwrap_or(Path::new(".")), workspace, profile)
    }

    /// Effective Iceberg table format version (`2` by default for S3 Tables, `3` otherwise).
    pub fn version(&self) -> u8 {
        match &self.s3_tables {
            Some(t) => t.iceberg_version.or(self.iceberg_version).unwrap_or(2),
            None => self.iceberg_version.unwrap_or(3),
        }
    }

    /// Effective read-only HTTP metrics address, or `None` when explicitly disabled.
    pub fn metrics_addr(&self) -> Option<&str> {
        self.metrics_addr.as_deref()
    }

    /// Active destination catalog backend.
    pub fn destination_kind(&self) -> DestinationKind {
        if self.s3_tables.is_some() {
            DestinationKind::S3Tables
        } else if self.iceberg_s3.is_some() {
            DestinationKind::IcebergS3
        } else if self.remote.is_some() {
            DestinationKind::Rest
        } else {
            DestinationKind::Local
        }
    }

    /// Whether the configured destination publishes to a remote object-store catalog.
    pub fn is_remote_destination(&self) -> bool {
        self.remote.is_some()
            || self.s3_tables.is_some()
            || self.iceberg_s3.as_ref().is_some_and(|cas| {
                let warehouse = cas.warehouse.trim();
                warehouse.contains("://") && !warehouse.starts_with("file://")
            })
    }

    /// Resolve the effective `iceberg-s3` namespace (falling back to `source.namespace` or
    /// `"default"`).
    pub fn resolved_iceberg_s3_namespace(&self) -> String {
        self.iceberg_s3
            .as_ref()
            .and_then(|c| c.namespace.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| self.source.as_ref().map(|s| s.namespace.as_str()))
            .unwrap_or("default")
            .to_owned()
    }

    /// Resolve the effective `iceberg_rest` namespace (falling back to `source.namespace` or
    /// `"default"`).
    pub fn resolved_rest_namespace(&self) -> String {
        self.remote
            .as_ref()
            .and_then(|r| r.namespace.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| self.source.as_ref().map(|s| s.namespace.as_str()))
            .unwrap_or("default")
            .to_owned()
    }

    /// Return the effective `(Retention, interval)` for periodic non-blocking online GC in
    /// `postberg run`, or `None` when online GC is disabled or not authorized.
    pub fn online_gc_settings(&self) -> Result<Option<(Retention, std::time::Duration)>> {
        if self.online_gc == Some(false) || self.gc_interval_ms == Some(0) {
            return Ok(None);
        }
        let interval = std::time::Duration::from_millis(
            self.gc_interval_ms.unwrap_or(DEFAULT_ONLINE_GC_INTERVAL_MS),
        );
        match self.retention {
            Some(
                ret @ Retention::Postberg {
                    list_delete_granted: true,
                    ..
                },
            ) => Ok(Some((ret, interval))),
            Some(Retention::Postberg {
                exclusion,
                min_snapshots_to_keep,
                max_snapshot_age_ms,
                max_snapshot_age_hours,
                ..
            }) if self.online_gc == Some(true) && !self.is_remote_destination() => Ok(Some((
                Retention::Postberg {
                    exclusion,
                    list_delete_granted: true,
                    min_snapshots_to_keep,
                    max_snapshot_age_ms,
                    max_snapshot_age_hours,
                },
                interval,
            ))),
            None if self.online_gc == Some(true) && !self.is_remote_destination() => Ok(Some((
                Retention::postberg(postberg_iceberg::Exclusion::InceptionExclusion, true),
                interval,
            ))),
            _ if self.online_gc == Some(true) => bail!(CliError::new(
                "online_gc = true requires destination.retention with retention_owner = \"postberg\" and list_delete_granted = true"
            )),
            _ => Ok(None),
        }
    }

    /// Resolve the protected checkpoint prefix for an `iceberg-s3` destination.
    ///
    /// When `checkpoint_location` is omitted, defaults to
    /// `<warehouse>/_postberg_state/<slot>` so single-bucket serverless deployments work
    /// with only PostgreSQL connection details and `destination.warehouse`.
    pub fn resolved_iceberg_s3_checkpoint_location(&self) -> Result<String> {
        let cas = self
            .iceberg_s3
            .as_ref()
            .ok_or_raise(|| CliError::new("missing iceberg-s3 destination"))?;
        let warehouse = validate_uri(&cas.warehouse, "destination.warehouse")?;
        let ns = self.resolved_iceberg_s3_namespace();
        let ns_path = postberg_iceberg::encoded_namespace_path(&ns).map_err(from_exn)?;
        let catalog_prefix = format!("{warehouse}/_catalog");
        let ns_prefix = format!("{warehouse}/{ns_path}");
        let prefix = match self
            .checkpoint_location
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(explicit) => validate_uri(explicit, "destination.checkpoint_location")?,
            None => {
                let slot = self
                    .source
                    .as_ref()
                    .map(|s| s.slot.as_str())
                    .unwrap_or("default");
                ensure!(
                    !slot.is_empty() && !slot.contains('/') && !matches!(slot, "." | ".."),
                    CliError::new("invalid checkpoint slot")
                );
                format!("{warehouse}/_postberg_state/{slot}")
            }
        };
        let overlaps = |a: &str, b: &str| {
            a == b || a.starts_with(&format!("{b}/")) || b.starts_with(&format!("{a}/"))
        };
        ensure!(
            !overlaps(&prefix, &catalog_prefix) && !overlaps(&prefix, &ns_prefix),
            CliError::new(
                "iceberg-s3 checkpoint_location must not overlap _catalog or table data prefix"
            )
        );
        Ok(prefix)
    }

    /// Declarative table list from `[source]`, or empty when `[source]` is omitted (e.g. `demo`).
    pub fn declared_tables(&self) -> Result<Vec<String>> {
        match &self.source {
            Some(source) => source.table_names().map_err(from_exn),
            None => Ok(Vec::new()),
        }
    }

    /// Validate destination backend exclusivity, multi-table ambiguity, and target ref.
    pub fn validate_destination(&self) -> Result<()> {
        let remote_count = usize::from(self.remote.is_some())
            + usize::from(self.s3_tables.is_some())
            + usize::from(self.iceberg_s3.is_some());
        ensure!(
            remote_count <= 1,
            CliError::new(
                "choose at most one remote destination ([remote], [s3_tables], or [iceberg_s3])"
            )
        );
        let multi = self.source.as_ref().is_some_and(|s| s.tables.is_some());
        for (table, target) in self
            .remote
            .iter()
            .map(|r| (&r.table, &r.target_ref))
            .chain(self.s3_tables.iter().map(|t| (&t.table, &t.target_ref)))
            .chain(self.iceberg_s3.iter().map(|c| (&c.table, &c.target_ref)))
        {
            ensure!(
                !multi || table.is_none(),
                CliError::new("destination.table is ambiguous with source.tables")
            );
            ensure!(
                target.as_deref().is_none_or(|v| v == "main"),
                CliError::new("only target_ref main is supported")
            );
        }
        if let Some(r) = &self.remote {
            if let Some(uri) = &r.uri {
                ensure!(
                    !uri.trim().is_empty(),
                    CliError::new("destination.uri must not be empty for iceberg_rest")
                );
                ensure!(
                    r.tables_url.trim().is_empty(),
                    CliError::new(
                        "conflicting REST destination fields: specify either `tables_url` or `uri`, not both"
                    )
                );
                if let Some(ns) = r.namespace.as_deref() {
                    let _ = postberg_iceberg::encoded_namespace_path(ns).map_err(from_exn)?;
                }
            } else {
                ensure!(
                    !r.tables_url.trim().is_empty(),
                    CliError::new(
                        "destination.tables_url is required for destination.kind = \"rest\""
                    )
                );
                ensure!(
                    !r.location.trim().is_empty(),
                    CliError::new(
                        "destination.location is required for destination.kind = \"rest\""
                    )
                );
                ensure!(
                    !r.endpoint.trim().is_empty(),
                    CliError::new(
                        "destination.endpoint is required for destination.kind = \"rest\""
                    )
                );
                ensure!(
                    !r.region.trim().is_empty(),
                    CliError::new("destination.region is required for destination.kind = \"rest\"")
                );
                ensure!(
                    r.warehouse.is_none() && r.prefix.is_none(),
                    CliError::new(
                        "destination.warehouse and destination.prefix require base REST `uri` instead of `tables_url`"
                    )
                );
            }
        }
        if let Some(cas) = &self.iceberg_s3 {
            let _ = validate_uri(&cas.warehouse, "destination.warehouse")?;
            let cp = self.resolved_iceberg_s3_checkpoint_location()?;
            for scratch in std::iter::once(&self.directory).chain(self.spool_dir.iter()) {
                if cas.warehouse.starts_with("file:") || cp.starts_with("file:") {
                    let local = resolve_uri(&scratch.to_string_lossy(), Path::new("."))?;
                    for durable in [&cas.warehouse, &cp] {
                        ensure!(
                            local != *durable
                                && !local.starts_with(&format!("{durable}/"))
                                && !durable.starts_with(&format!("{local}/")),
                            CliError::new("scratch must be separate from durable storage")
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// Partition the process-wide primary-key index memory budget across `table_count` tables.
    pub fn index_budget(&self, table_count: usize) -> Result<IndexBudget> {
        let total_cache = self
            .index_cache_bytes
            .unwrap_or(postberg_engine::memory_budget().index_cache);
        let total_wb = self
            .index_write_buffer_bytes
            .unwrap_or(postberg_engine::memory_budget().index_write_buffer);
        let max_index = postberg_engine::memory_budget().ceiling as u64 / 5;
        let budget =
            IndexBudget::for_tables(total_cache, total_wb, table_count).map_err(from_exn)?;
        let aggregate = budget
            .total_bytes()
            .saturating_mul(u64::try_from(table_count.max(1)).map_err(failure)?);
        ensure!(
            aggregate <= max_index,
            CliError::new(format!(
                "aggregate index budget ({aggregate} B) exceeds 20% process pool ({max_index} B)"
            ))
        );
        Ok(budget)
    }

    /// Effective local spool disk and descriptor quotas.
    pub fn spool_limits(&self) -> SpoolLimits {
        let dir = self.spool_dir.as_ref().unwrap_or(&self.directory);
        let space = dir.ancestors().find_map(|p| {
            let path = if p.as_os_str().is_empty() {
                Path::new(".")
            } else {
                p
            };
            postberg_engine::admission::space(path).ok()
        });
        self.limits_for(space, postberg_engine::open_file_limit())
    }

    fn limits_for(
        &self,
        space: Option<postberg_engine::admission::Space>,
        fds: Option<u64>,
    ) -> SpoolLimits {
        let reserve_bytes = self
            .spool_reserve_bytes
            .unwrap_or_else(|| space.map_or(256 << 20, |s| s.bytes / 50));
        let max_bytes = self.spool_max_bytes.unwrap_or_else(|| {
            space.map_or(10 << 30, |s| {
                (s.free_bytes / 2).min(s.free_bytes.saturating_sub(reserve_bytes))
            })
        });
        SpoolLimits {
            max_bytes,
            max_xids: self.spool_max_xids.unwrap_or(256),
            max_fds: self.spool_max_fds.unwrap_or(fds.unwrap_or(1024) / 2),
            reserve_bytes,
            reserve_inodes: self.spool_reserve_inodes.unwrap_or(1024),
        }
    }

    /// Whether temporary filesystems (e.g. `tmpfs`) are permitted for `spool_dir`.
    pub fn allow_tmp_spool(&self) -> bool {
        self.allow_tmp_spool.unwrap_or(cfg!(test))
    }

    /// Maximum PostgreSQL logical replication wire frame size in bytes.
    pub fn wire_limit(&self) -> u32 {
        self.max_wire_frame_bytes
            .unwrap_or(postberg_pg::DEFAULT_MAX_WIRE_FRAME_BYTES)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSource {
    sslmode: Option<SslMode>,
    sslrootcert: Option<PathBuf>,
    host: String,
    port: Option<u16>,
    user: String,
    database: String,
    slot: String,
    publication: String,
    namespace: Option<String>,
    table: Option<String>,
    tables: Option<Vec<String>>,
}

impl RawSource {
    fn into_source(self) -> Result<Source> {
        let port = self.port.unwrap_or(DEFAULT_PG_PORT);
        let namespace = self
            .namespace
            .unwrap_or_else(|| DEFAULT_PG_NAMESPACE.to_owned());
        ensure!(
            !self.host.trim().is_empty(),
            CliError::new("source.host must not be empty")
        );
        ensure!(
            port > 0,
            CliError::new("source.port must be greater than 0")
        );
        ensure!(
            !self.user.trim().is_empty(),
            CliError::new("source.user must not be empty")
        );
        ensure!(
            !self.database.trim().is_empty(),
            CliError::new("source.database must not be empty")
        );
        ensure!(
            !self.slot.trim().is_empty(),
            CliError::new("source.slot must not be empty")
        );
        ensure!(
            !self.publication.trim().is_empty(),
            CliError::new("source.publication must not be empty")
        );
        ensure!(
            !namespace.trim().is_empty(),
            CliError::new("source.namespace must not be empty")
        );
        ensure!(
            !(self.table.is_some() && self.tables.is_some()),
            CliError::new(
                "conflicting config fields: specify either `source.table` or `source.tables`, not both"
            )
        );
        let source = Source {
            sslmode: self.sslmode,
            sslrootcert: self.sslrootcert,
            host: self.host,
            port,
            user: self.user,
            database: self.database,
            slot: self.slot,
            publication: self.publication,
            namespace,
            table: self.table,
            tables: self.tables,
        };
        let _ = source.table_names().map_err(from_exn)?;
        Ok(source)
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDestination {
    workspace: Option<PathBuf>,
    catalog: Option<String>,
    profile: Option<String>,
    #[serde(alias = "type")]
    kind: Option<DestinationKind>,
    directory: Option<PathBuf>,
    iceberg_version: Option<u8>,
    checkpoint_location: Option<String>,
    retention: Option<Retention>,
    trust_external_replacements: Option<bool>,
    target_ref: Option<String>,
    table: Option<String>,
    // REST fields
    tables_url: Option<String>,
    uri: Option<String>,
    prefix: Option<String>,
    location: Option<String>,
    endpoint: Option<String>,
    region: Option<String>,
    s3_url_style: Option<postberg_iceberg::S3UrlStyle>,
    sigv4_region: Option<String>,
    sigv4_service: Option<String>,
    #[serde(skip)]
    rest_auth: Option<postberg_iceberg::RestAuth>,
    // S3 Tables fields
    table_bucket_arn: Option<String>,
    namespace: Option<String>,
    signing_service: Option<String>,
    aws_profile: Option<String>,
    managed_compaction: Option<bool>,
    // Serverless iceberg-s3 (or REST warehouse) field
    warehouse: Option<String>,
}

#[derive(Default)]
struct DestinationParts {
    directory: Option<PathBuf>,
    iceberg_version: Option<u8>,
    checkpoint_location: Option<String>,
    retention: Option<Retention>,
    trust_external_replacements: Option<bool>,
    remote: Option<Remote>,
    s3_tables: Option<S3Tables>,
    iceberg_s3: Option<IcebergS3>,
}

impl RawDestination {
    fn resolve_kind(&self) -> Result<DestinationKind> {
        if let Some(kind) = self.kind {
            return Ok(kind);
        }
        match (
            self.tables_url.is_some(),
            self.table_bucket_arn.is_some(),
            self.warehouse.is_some() || self.uri.is_some(),
        ) {
            (true, false, false) => Ok(DestinationKind::Rest),
            (false, true, false) => Ok(DestinationKind::S3Tables),
            (false, false, true) => Ok(DestinationKind::IcebergS3),
            (false, false, false) => Ok(DestinationKind::Local),
            _ => bail!(CliError::new(
                "conflicting [destination] fields: combine only one of `tables_url` (rest), `table_bucket_arn` (s3-tables), or `warehouse` (iceberg-s3)"
            )),
        }
    }

    fn forbid(present: bool, name: &str, kind: DestinationKind) -> Result<()> {
        ensure!(
            !present,
            CliError::new(format!(
                "destination.{name} is not valid for destination.kind = \"{}\"",
                kind.as_str()
            ))
        );
        Ok(())
    }

    fn require_non_empty(
        field: Option<String>,
        name: &str,
        kind: DestinationKind,
    ) -> Result<String> {
        match field {
            Some(v) if !v.trim().is_empty() => Ok(v),
            _ => bail!(CliError::new(format!(
                "destination.{name} is required for destination.kind = \"{}\"",
                kind.as_str()
            ))),
        }
    }

    fn into_parts(self) -> Result<DestinationParts> {
        let kind = self.resolve_kind()?;
        let iceberg_version = self.iceberg_version;
        let checkpoint_location = self.checkpoint_location;
        let retention = self.retention;
        let trust_external_replacements = self.trust_external_replacements;

        match kind {
            DestinationKind::Local => {
                Self::forbid(self.tables_url.is_some(), "tables_url", kind)?;
                Self::forbid(self.location.is_some(), "location", kind)?;
                Self::forbid(self.endpoint.is_some(), "endpoint", kind)?;
                Self::forbid(self.region.is_some(), "region", kind)?;
                Self::forbid(self.table_bucket_arn.is_some(), "table_bucket_arn", kind)?;
                Self::forbid(self.namespace.is_some(), "namespace", kind)?;
                Self::forbid(self.signing_service.is_some(), "signing_service", kind)?;
                Self::forbid(self.aws_profile.is_some(), "aws_profile", kind)?;
                Self::forbid(
                    self.managed_compaction.is_some(),
                    "managed_compaction",
                    kind,
                )?;
                Self::forbid(self.table.is_some(), "table", kind)?;
                Self::forbid(self.target_ref.is_some(), "target_ref", kind)?;
                Self::forbid(self.warehouse.is_some(), "warehouse", kind)?;
                Self::forbid(self.uri.is_some(), "uri", kind)?;
                Self::forbid(self.prefix.is_some(), "prefix", kind)?;
                Self::forbid(self.s3_url_style.is_some(), "s3_url_style", kind)?;
                Self::forbid(self.sigv4_region.is_some(), "sigv4_region", kind)?;
                Self::forbid(self.sigv4_service.is_some(), "sigv4_service", kind)?;
                Ok(DestinationParts {
                    directory: self.directory,
                    iceberg_version,
                    checkpoint_location,
                    retention,
                    trust_external_replacements,
                    remote: None,
                    s3_tables: None,
                    iceberg_s3: None,
                })
            }
            DestinationKind::Rest => {
                ensure!(
                    self.directory.is_none(),
                    CliError::new(
                        "destination.directory is only valid for local destinations; set scratch.directory for local state"
                    )
                );
                Self::forbid(self.table_bucket_arn.is_some(), "table_bucket_arn", kind)?;
                Self::forbid(self.signing_service.is_some(), "signing_service", kind)?;
                Self::forbid(self.aws_profile.is_some(), "aws_profile", kind)?;
                Self::forbid(
                    self.managed_compaction.is_some(),
                    "managed_compaction",
                    kind,
                )?;
                let remote = if let Some(uri) = self.uri {
                    ensure!(
                        !uri.trim().is_empty(),
                        CliError::new(
                            "destination.uri is required for destination.kind = \"rest\""
                        )
                    );
                    ensure!(
                        self.tables_url.is_none(),
                        CliError::new(
                            "conflicting REST destination fields: specify either `tables_url` or `uri`, not both"
                        )
                    );
                    if let Some(ns) = self.namespace.as_deref() {
                        let _ = postberg_iceberg::encoded_namespace_path(ns).map_err(from_exn)?;
                    }
                    Remote {
                        target_ref: self.target_ref,
                        tables_url: String::new(),
                        uri: Some(uri),
                        warehouse: self.warehouse.filter(|v| !v.trim().is_empty()),
                        prefix: self.prefix.filter(|v| !v.trim().is_empty()),
                        namespace: self.namespace,
                        table: self.table,
                        location: self.location.unwrap_or_default(),
                        endpoint: self.endpoint.unwrap_or_default(),
                        region: self.region.unwrap_or_default(),
                        s3_url_style: self.s3_url_style.unwrap_or_default(),
                        sigv4_region: self.sigv4_region,
                        sigv4_service: self.sigv4_service,
                    }
                } else {
                    Self::forbid(self.namespace.is_some(), "namespace", kind)?;
                    Self::forbid(self.warehouse.is_some(), "warehouse", kind)?;
                    Self::forbid(self.prefix.is_some(), "prefix", kind)?;
                    Self::forbid(self.sigv4_region.is_some(), "sigv4_region", kind)?;
                    Self::forbid(self.sigv4_service.is_some(), "sigv4_service", kind)?;
                    Remote {
                        target_ref: self.target_ref,
                        tables_url: Self::require_non_empty(self.tables_url, "tables_url", kind)?,
                        uri: None,
                        warehouse: None,
                        prefix: None,
                        namespace: None,
                        table: self.table,
                        location: Self::require_non_empty(self.location, "location", kind)?,
                        endpoint: Self::require_non_empty(self.endpoint, "endpoint", kind)?,
                        region: Self::require_non_empty(self.region, "region", kind)?,
                        s3_url_style: self.s3_url_style.unwrap_or_default(),
                        sigv4_region: None,
                        sigv4_service: None,
                    }
                };
                Ok(DestinationParts {
                    directory: None,
                    iceberg_version,
                    checkpoint_location,
                    retention,
                    trust_external_replacements,
                    remote: Some(remote),
                    s3_tables: None,
                    iceberg_s3: None,
                })
            }
            DestinationKind::S3Tables => {
                ensure!(
                    self.directory.is_none(),
                    CliError::new(
                        "destination.directory is only valid for local destinations; set scratch.directory for local state"
                    )
                );
                Self::forbid(self.tables_url.is_some(), "tables_url", kind)?;
                Self::forbid(self.location.is_some(), "location", kind)?;
                Self::forbid(self.warehouse.is_some(), "warehouse", kind)?;
                Self::forbid(self.prefix.is_some(), "prefix", kind)?;
                Self::forbid(self.s3_url_style.is_some(), "s3_url_style", kind)?;
                Self::forbid(self.sigv4_region.is_some(), "sigv4_region", kind)?;
                Self::forbid(self.sigv4_service.is_some(), "sigv4_service", kind)?;
                let table_bucket_arn =
                    merge_field("table_bucket_arn", self.table_bucket_arn, "uri", self.uri)?;
                let s3_tables = S3Tables {
                    managed_compaction: self.managed_compaction,
                    target_ref: self.target_ref,
                    table_bucket_arn: Self::require_non_empty(
                        table_bucket_arn,
                        "table_bucket_arn",
                        kind,
                    )?,
                    region: self.region,
                    namespace: Self::require_non_empty(self.namespace, "namespace", kind)?,
                    table: self.table,
                    endpoint: self.endpoint,
                    signing_service: self.signing_service,
                    aws_profile: self.aws_profile,
                    iceberg_version,
                };
                Ok(DestinationParts {
                    directory: None,
                    iceberg_version: None,
                    checkpoint_location,
                    retention,
                    trust_external_replacements,
                    remote: None,
                    s3_tables: Some(s3_tables),
                    iceberg_s3: None,
                })
            }
            DestinationKind::IcebergS3 => {
                ensure!(
                    self.directory.is_none(),
                    CliError::new(
                        "destination.directory is only valid for local destinations; set scratch.directory for local state"
                    )
                );
                Self::forbid(self.tables_url.is_some(), "tables_url", kind)?;
                Self::forbid(self.location.is_some(), "location", kind)?;
                Self::forbid(self.table_bucket_arn.is_some(), "table_bucket_arn", kind)?;
                Self::forbid(self.signing_service.is_some(), "signing_service", kind)?;
                Self::forbid(self.prefix.is_some(), "prefix", kind)?;
                Self::forbid(self.sigv4_region.is_some(), "sigv4_region", kind)?;
                Self::forbid(self.sigv4_service.is_some(), "sigv4_service", kind)?;
                Self::forbid(
                    self.managed_compaction.is_some(),
                    "managed_compaction",
                    kind,
                )?;
                let warehouse = Self::require_non_empty(
                    merge_field("warehouse", self.warehouse, "uri", self.uri)?,
                    "warehouse",
                    kind,
                )?;

                if let Some(ns) = self.namespace.as_deref() {
                    let _ = postberg_iceberg::encoded_namespace_path(ns).map_err(from_exn)?;
                }
                let iceberg_s3 = IcebergS3 {
                    warehouse,
                    namespace: self.namespace,
                    table: self.table,
                    endpoint: self.endpoint,
                    region: self.region,
                    aws_profile: self.aws_profile,
                    target_ref: self.target_ref,
                    s3_url_style: self.s3_url_style.unwrap_or_default(),
                };
                Ok(DestinationParts {
                    directory: None,
                    iceberg_version,
                    checkpoint_location,
                    retention,
                    trust_external_replacements,
                    remote: None,
                    s3_tables: None,
                    iceberg_s3: Some(iceberg_s3),
                })
            }
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSync {
    #[serde(alias = "data_dir")]
    directory: Option<PathBuf>,
    spool_dir: Option<PathBuf>,
    metrics_addr: Option<String>,
    flush_interval_ms: Option<u64>,
    flush_max_events: Option<usize>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawAdvanced {
    process_credit_bytes: Option<usize>,
    tx_spool_threshold_bytes: Option<usize>,
    max_wire_frame_bytes: Option<u32>,
    writer_epoch: Option<u64>,
    auto_bump_epoch: Option<bool>,
    drained_sweep: Option<String>,
    online_gc: Option<bool>,
    gc_interval_ms: Option<u64>,
    compaction_file_threshold: Option<usize>,
    compaction_memory_bytes: Option<usize>,
    spool_max_bytes: Option<u64>,
    spool_max_xids: Option<usize>,
    spool_max_fds: Option<u64>,
    spool_reserve_bytes: Option<u64>,
    spool_reserve_inodes: Option<u64>,
    allow_tmp_spool: Option<bool>,
    #[serde(alias = "fjall_cache_bytes")]
    index_cache_bytes: Option<u64>,
    #[serde(alias = "fjall_write_buffer_bytes")]
    index_write_buffer_bytes: Option<u64>,
    heartbeat_interval_ms: Option<u64>,
    heartbeat_write_timeout_ms: Option<u64>,
    wal_elevated_tte_secs: Option<u64>,
    wal_critical_tte_secs: Option<u64>,
    db_free_storage_bytes: Option<u64>,
    max_no_progress_replays: Option<u32>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    // Declarative sections
    source: Option<RawSource>,
    destination: Option<RawDestination>,
    #[serde(rename = "scratch", alias = "sync")]
    sync: Option<RawSync>,
    advanced: Option<RawAdvanced>,

    // Legacy flat top-level fields (100% backwards-compatible)
    directory: Option<PathBuf>,
    spool_dir: Option<PathBuf>,
    tx_spool_threshold_bytes: Option<usize>,
    max_wire_frame_bytes: Option<u32>,
    checkpoint_location: Option<String>,
    writer_epoch: Option<u64>,
    auto_bump_epoch: Option<bool>,
    drained_sweep: Option<String>,
    online_gc: Option<bool>,
    gc_interval_ms: Option<u64>,
    iceberg_version: Option<u8>,
    remote: Option<Remote>,
    s3_tables: Option<S3Tables>,
    iceberg_s3: Option<IcebergS3>,
    flush_interval_ms: Option<u64>,
    flush_max_events: Option<usize>,
    compaction_file_threshold: Option<usize>,
    compaction_memory_bytes: Option<usize>,
    trust_external_replacements: Option<bool>,
    retention: Option<Retention>,
    spool_max_bytes: Option<u64>,
    spool_max_xids: Option<usize>,
    spool_max_fds: Option<u64>,
    spool_reserve_bytes: Option<u64>,
    spool_reserve_inodes: Option<u64>,
    allow_tmp_spool: Option<bool>,
    #[serde(alias = "fjall_cache_bytes")]
    index_cache_bytes: Option<u64>,
    #[serde(alias = "fjall_write_buffer_bytes")]
    index_write_buffer_bytes: Option<u64>,
    heartbeat_interval_ms: Option<u64>,
    heartbeat_write_timeout_ms: Option<u64>,
    wal_elevated_tte_secs: Option<u64>,
    wal_critical_tte_secs: Option<u64>,
    db_free_storage_bytes: Option<u64>,
    max_no_progress_replays: Option<u32>,
}

fn merge_field<T>(
    legacy_name: &str,
    legacy: Option<T>,
    modern_name: &str,
    modern: Option<T>,
) -> Result<Option<T>> {
    match (legacy, modern) {
        (Some(_), Some(_)) => bail!(CliError::new(format!(
            "conflicting config fields: specify either `{legacy_name}` or `{modern_name}`, not both"
        ))),
        (Some(v), None) | (None, Some(v)) => Ok(Some(v)),
        (None, None) => Ok(None),
    }
}

fn resolve_uri(raw: &str, base: &Path) -> Result<String> {
    let raw = raw.trim();
    ensure!(!raw.is_empty(), CliError::new("empty warehouse path"));
    if raw.contains("://") && !raw.starts_with("file:///") {
        return validate_uri(raw, "destination.warehouse");
    }
    let path = base.join(raw.strip_prefix("file://").unwrap_or(raw));
    let absolute = std::path::absolute(path).map_err(failure)?;
    let mut clean = PathBuf::new();
    for part in absolute.components() {
        if part == std::path::Component::ParentDir {
            clean.pop();
        } else {
            clean.push(part);
        }
        if clean.try_exists().map_err(failure)? {
            clean = clean.canonicalize().map_err(failure)?;
        }
    }
    ensure!(
        clean.parent().is_some(),
        CliError::new("cannot use filesystem root")
    );
    Ok(format!(
        "file://{}",
        clean
            .to_str()
            .ok_or_raise(|| CliError::new("non-UTF8 path"))?
    ))
}
fn validate_uri(raw: &str, field: &str) -> Result<String> {
    if raw.starts_with("file:///") {
        return Ok(raw.to_owned());
    }
    let trimmed = raw.trim();
    let rest = trimmed
        .strip_prefix("s3://")
        .or_else(|| trimmed.strip_prefix("s3a://"))
        .ok_or_raise(|| CliError::new(format!("{field} must be an s3:// or s3a:// URI")))?
        .trim_end_matches('/');
    let mut parts = rest.split('/');
    let bucket = parts.next().unwrap_or_default();
    ensure!(
        !bucket.is_empty()
            && bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b)),
        CliError::new(format!("{field} must specify a valid S3 bucket name"))
    );
    for seg in parts {
        ensure!(
            !seg.is_empty() && !matches!(seg, "." | ".."),
            CliError::new(format!("{field} contains an invalid path segment"))
        );
    }
    Ok(format!("s3://{rest}"))
}

fn validate_iceberg_version(version: Option<u8>, field: &str) -> Result<()> {
    if let Some(v) = version {
        ensure!(
            matches!(v, 2 | 3),
            CliError::new(format!(
                "invalid {field} {v}: expected Iceberg version 2 or 3"
            ))
        );
    }
    Ok(())
}

/// Normalize `sync.metrics_addr`.
///
/// - Omitted (`None`): defaults to `"127.0.0.1:9108"`.
/// - `""` or `"off"` (case-insensitive): disables the metrics server (`None`).
/// - Otherwise: must be a valid `SocketAddr` or `HOST:PORT` string.
pub fn parse_metrics_addr(raw: Option<&str>) -> Result<Option<String>> {
    let Some(raw) = raw else {
        return Ok(Some(DEFAULT_METRICS_ADDR.to_owned()));
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("off") {
        return Ok(None);
    }
    if trimmed.parse::<SocketAddr>().is_ok() {
        return Ok(Some(trimmed.to_owned()));
    }
    if let Some((host, port)) = trimmed.rsplit_once(':')
        && !host.is_empty()
        && !host.contains("://")
        && !host.contains(':')
        && !host.chars().any(char::is_whitespace)
        && !port.chars().any(char::is_whitespace)
        && port.parse::<u16>().is_ok()
    {
        return Ok(Some(trimmed.to_owned()));
    }
    bail!(CliError::new(format!(
        "invalid sync.metrics_addr `{raw}`: expected HOST:PORT, \"\", or \"off\""
    )))
}

impl RawConfig {
    fn normalize(self) -> Result<Config> {
        self.normalize_at(Path::new("."), None, None)
    }
    fn normalize_at(
        mut self,
        base: &Path,
        workspace: Option<&Path>,
        profile: Option<&str>,
    ) -> Result<Config> {
        let mut credentials = None;
        let mut rest_profile = None;
        let mut rest_auth = None;
        if let Some(d) = self.destination.as_mut() {
            credentials = workspace::bind(d, base, workspace, profile)?;
            rest_auth = d.rest_auth.take();
            if d.resolve_kind()? == DestinationKind::Rest {
                rest_profile = d.aws_profile.take();
            }
        }
        if self.destination.is_some() {
            ensure!(
                self.remote.is_none(),
                CliError::new(
                    "conflicting destination config: cannot combine [destination] with legacy [remote]"
                )
            );
            ensure!(
                self.s3_tables.is_none(),
                CliError::new(
                    "conflicting destination config: cannot combine [destination] with legacy [s3_tables]"
                )
            );
            ensure!(
                self.iceberg_s3.is_none(),
                CliError::new(
                    "conflicting destination config: cannot combine [destination] with legacy [iceberg_s3]"
                )
            );
        }
        let legacy_remotes = usize::from(self.remote.is_some())
            + usize::from(self.s3_tables.is_some())
            + usize::from(self.iceberg_s3.is_some());
        ensure!(
            legacy_remotes <= 1,
            CliError::new(
                "choose at most one remote destination ([remote], [s3_tables], or [iceberg_s3])"
            )
        );

        let has_destination = self.destination.is_some();
        let sync = self.sync.unwrap_or_default();
        let adv = self.advanced.unwrap_or_default();

        let dest = match self.destination {
            Some(dest) => dest.into_parts()?,
            None => DestinationParts::default(),
        };

        if has_destination
            && dest
                .s3_tables
                .as_ref()
                .and_then(|t| t.iceberg_version)
                .is_some()
        {
            ensure!(
                self.iceberg_version.is_none(),
                CliError::new(
                    "conflicting config fields: specify either `iceberg_version` or `destination.iceberg_version`, not both"
                )
            );
        }

        let remote = self.remote.or(dest.remote);
        let s3_tables = self.s3_tables.or(dest.s3_tables);
        let iceberg_s3 = self.iceberg_s3.or(dest.iceberg_s3);
        let iceberg_version = merge_field(
            "iceberg_version",
            self.iceberg_version,
            "destination.iceberg_version",
            dest.iceberg_version,
        )?;

        // Resolve `directory` across legacy top-level, `[sync].directory`, and
        // `[destination].directory`.
        let legacy_or_sync_dir = merge_field(
            "directory",
            self.directory,
            "sync.directory",
            sync.directory,
        )?;
        let directory = merge_field(
            "directory / sync.directory",
            legacy_or_sync_dir,
            "destination.directory",
            dest.directory,
        )?
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_raise(|| {
            CliError::new(
                "missing directory: set scratch.directory, destination.directory (for local), or top-level directory",
            )
        })?;

        let source = self.source.map(RawSource::into_source).transpose()?;
        let metrics_addr = parse_metrics_addr(sync.metrics_addr.as_deref())?;

        let mut config = Config {
            credentials,
            rest_profile,
            rest_auth,
            directory,
            spool_dir: merge_field(
                "spool_dir",
                self.spool_dir,
                "sync.spool_dir",
                sync.spool_dir,
            )?,
            process_credit_bytes: adv.process_credit_bytes,
            tx_spool_threshold_bytes: merge_field(
                "tx_spool_threshold_bytes",
                self.tx_spool_threshold_bytes,
                "advanced.tx_spool_threshold_bytes",
                adv.tx_spool_threshold_bytes,
            )?,
            max_wire_frame_bytes: merge_field(
                "max_wire_frame_bytes",
                self.max_wire_frame_bytes,
                "advanced.max_wire_frame_bytes",
                adv.max_wire_frame_bytes,
            )?,
            checkpoint_location: merge_field(
                "checkpoint_location",
                self.checkpoint_location,
                "destination.checkpoint_location",
                dest.checkpoint_location,
            )?,
            writer_epoch: merge_field(
                "writer_epoch",
                self.writer_epoch,
                "advanced.writer_epoch",
                adv.writer_epoch,
            )?,
            writer_epoch_override: false,
            auto_bump_epoch: merge_field(
                "auto_bump_epoch",
                self.auto_bump_epoch,
                "advanced.auto_bump_epoch",
                adv.auto_bump_epoch,
            )?,
            drained_sweep: merge_field(
                "drained_sweep",
                self.drained_sweep,
                "advanced.drained_sweep",
                adv.drained_sweep,
            )?,
            source,
            iceberg_version,
            remote,
            s3_tables,
            iceberg_s3,
            flush_interval_ms: merge_field(
                "flush_interval_ms",
                self.flush_interval_ms,
                "sync.flush_interval_ms",
                sync.flush_interval_ms,
            )?,
            flush_max_events: merge_field(
                "flush_max_events",
                self.flush_max_events,
                "sync.flush_max_events",
                sync.flush_max_events,
            )?,
            compaction_file_threshold: merge_field(
                "compaction_file_threshold",
                self.compaction_file_threshold,
                "advanced.compaction_file_threshold",
                adv.compaction_file_threshold,
            )?,
            compaction_memory_bytes: merge_field(
                "compaction_memory_bytes",
                self.compaction_memory_bytes,
                "advanced.compaction_memory_bytes",
                adv.compaction_memory_bytes,
            )?,
            trust_external_replacements: merge_field(
                "trust_external_replacements",
                self.trust_external_replacements,
                "destination.trust_external_replacements",
                dest.trust_external_replacements,
            )?,
            retention: merge_field(
                "retention",
                self.retention,
                "destination.retention",
                dest.retention,
            )?,
            online_gc: merge_field(
                "online_gc",
                self.online_gc,
                "advanced.online_gc",
                adv.online_gc,
            )?,
            gc_interval_ms: merge_field(
                "gc_interval_ms",
                self.gc_interval_ms,
                "advanced.gc_interval_ms",
                adv.gc_interval_ms,
            )?,
            spool_max_bytes: merge_field(
                "spool_max_bytes",
                self.spool_max_bytes,
                "advanced.spool_max_bytes",
                adv.spool_max_bytes,
            )?,
            spool_max_xids: merge_field(
                "spool_max_xids",
                self.spool_max_xids,
                "advanced.spool_max_xids",
                adv.spool_max_xids,
            )?,
            spool_max_fds: merge_field(
                "spool_max_fds",
                self.spool_max_fds,
                "advanced.spool_max_fds",
                adv.spool_max_fds,
            )?,
            spool_reserve_bytes: merge_field(
                "spool_reserve_bytes",
                self.spool_reserve_bytes,
                "advanced.spool_reserve_bytes",
                adv.spool_reserve_bytes,
            )?,
            spool_reserve_inodes: merge_field(
                "spool_reserve_inodes",
                self.spool_reserve_inodes,
                "advanced.spool_reserve_inodes",
                adv.spool_reserve_inodes,
            )?,
            allow_tmp_spool: merge_field(
                "allow_tmp_spool",
                self.allow_tmp_spool,
                "advanced.allow_tmp_spool",
                adv.allow_tmp_spool,
            )?,
            index_cache_bytes: merge_field(
                "index_cache_bytes",
                self.index_cache_bytes,
                "advanced.index_cache_bytes",
                adv.index_cache_bytes,
            )?,
            index_write_buffer_bytes: merge_field(
                "index_write_buffer_bytes",
                self.index_write_buffer_bytes,
                "advanced.index_write_buffer_bytes",
                adv.index_write_buffer_bytes,
            )?,
            heartbeat_interval_ms: merge_field(
                "heartbeat_interval_ms",
                self.heartbeat_interval_ms,
                "advanced.heartbeat_interval_ms",
                adv.heartbeat_interval_ms,
            )?,
            heartbeat_write_timeout_ms: merge_field(
                "heartbeat_write_timeout_ms",
                self.heartbeat_write_timeout_ms,
                "advanced.heartbeat_write_timeout_ms",
                adv.heartbeat_write_timeout_ms,
            )?,
            wal_elevated_tte_secs: merge_field(
                "wal_elevated_tte_secs",
                self.wal_elevated_tte_secs,
                "advanced.wal_elevated_tte_secs",
                adv.wal_elevated_tte_secs,
            )?,
            wal_critical_tte_secs: merge_field(
                "wal_critical_tte_secs",
                self.wal_critical_tte_secs,
                "advanced.wal_critical_tte_secs",
                adv.wal_critical_tte_secs,
            )?,
            db_free_storage_bytes: merge_field(
                "db_free_storage_bytes",
                self.db_free_storage_bytes,
                "advanced.db_free_storage_bytes",
                adv.db_free_storage_bytes,
            )?,
            max_no_progress_replays: merge_field(
                "max_no_progress_replays",
                self.max_no_progress_replays,
                "advanced.max_no_progress_replays",
                adv.max_no_progress_replays,
            )?,
            metrics_addr,
        };

        validate_iceberg_version(config.iceberg_version, "iceberg_version")?;
        if let Some(t) = &config.s3_tables {
            validate_iceberg_version(t.iceberg_version, "s3_tables.iceberg_version")?;
        }
        if let Some(cas) = config.iceberg_s3.as_mut() {
            cas.warehouse = resolve_uri(&cas.warehouse, base)?;
            config.checkpoint_location =
                config.checkpoint_location.filter(|v| !v.trim().is_empty());
            if let Some(cp) = config.checkpoint_location.as_mut() {
                *cp = resolve_uri(cp, base)?;
            }
            config.retention.get_or_insert(Retention::postberg(
                postberg_iceberg::Exclusion::InceptionExclusion,
                false,
            ));
        }
        config.validate_destination()?;
        let _ = config.online_gc_settings()?;
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type TestResult<T = ()> = std::result::Result<T, exn::Exn>;

    #[test]
    fn spool_limits_track_volume_descriptors_and_overrides() {
        let disk = |gib| {
            Some(postberg_engine::admission::Space {
                bytes: gib << 30,
                free_bytes: gib << 29,
                inodes: 0,
                free_inodes: 0,
            })
        };
        let mut c = Config::default();
        let small = c.limits_for(disk(2u64), Some(128));
        let large = c.limits_for(disk(1024u64), Some(8192));
        assert_eq!((small.max_bytes, small.max_fds), (512 << 20, 64));
        assert_eq!((large.max_bytes, large.max_fds), (256 << 30, 4096));
        assert!(large.reserve_bytes > small.reserve_bytes);
        c.spool_reserve_bytes = Some(1 << 30);
        assert_eq!(c.limits_for(disk(2), None).max_bytes, 0);
        c.spool_max_bytes = Some(123);
        c.spool_max_fds = Some(9);
        let custom = c.limits_for(disk(1024), Some(8192));
        assert_eq!(
            (custom.max_bytes, custom.reserve_bytes, custom.max_fds),
            (123, 1 << 30, 9)
        );
    }

    #[test]
    fn parses_legacy_example_configs_identically() -> TestResult<()> {
        let default_cfg = Config::default();
        assert_eq!(default_cfg.metrics_addr(), Some(DEFAULT_METRICS_ADDR));
        assert_eq!(default_cfg.declared_tables()?, Vec::<String>::new());
        let budget_16 = default_cfg.index_budget(16)?;
        assert!(
            budget_16.total_bytes() * 16 <= postberg_engine::memory_budget().ceiling as u64 / 5
        );

        let local = Config::parse_str(include_str!("../../../postberg.example.toml"))?;
        assert_eq!(local.directory, PathBuf::from("./postberg-data"));
        assert_eq!(
            local.spool_dir,
            Some(PathBuf::from("./postberg-data/spool"))
        );
        assert_eq!(local.version(), 3);
        assert_eq!(local.destination_kind(), DestinationKind::IcebergS3);
        assert!(!local.is_remote_destination());
        assert_eq!(local.metrics_addr(), Some(DEFAULT_METRICS_ADDR));
        assert_eq!(local.tx_spool_threshold_bytes, Some(8_388_608));
        assert_eq!(local.max_wire_frame_bytes, Some(67_108_864));
        assert_eq!(local.writer_epoch, Some(1));
        assert_eq!(local.declared_tables()?, vec!["items"]);
        assert_eq!(
            local.source.as_ref().unwrap().sslmode.unwrap_or_default(),
            SslMode::Prefer
        );

        let local_via_serde: Config =
            toml::from_str(include_str!("../../../postberg.example.toml"))?;
        assert_eq!(local_via_serde.directory, local.directory);
        assert_eq!(local_via_serde.metrics_addr(), Some(DEFAULT_METRICS_ADDR));

        let mut managed =
            Config::parse_str(include_str!("../../../postberg.rds-s3tables.example.toml"))?;
        assert_eq!(managed.directory, PathBuf::from("./postberg-data/items"));
        assert_eq!(
            managed.checkpoint_location.as_deref(),
            Some("s3://my-protected-bucket/checkpoints/items")
        );
        assert_eq!(managed.destination_kind(), DestinationKind::S3Tables);
        assert_eq!(managed.version(), 2);
        assert_eq!(managed.metrics_addr(), Some(DEFAULT_METRICS_ADDR));
        assert_eq!(
            managed.source.as_ref().unwrap().sslmode,
            Some(SslMode::VerifyFull)
        );
        assert_eq!(
            managed.s3_tables.as_ref().unwrap().checkpoint_region()?,
            "us-east-1"
        );
        managed.s3_tables.as_mut().unwrap().iceberg_version = None;
        assert_eq!(managed.version(), 2);
        managed.s3_tables.as_mut().unwrap().iceberg_version = Some(3);
        assert_eq!(managed.version(), 3);
        Ok(())
    }

    #[test]
    fn parses_declarative_three_section_local_rest_and_s3_tables() -> TestResult<()> {
        let local = Config::parse_str(
            r#"
            [source]
            host = "127.0.0.1"
            database = "app"
            user = "postberg"
            slot = "postberg_slot"
            publication = "postberg_pub"
            tables = ["items", "orders"]

            [destination]
            directory = "./data"

            [sync]
            spool_dir = "./data/spool"
            flush_interval_ms = 250
            flush_max_events = 2000
            "#,
        )?;
        assert_eq!(local.directory, PathBuf::from("./data"));
        assert_eq!(local.spool_dir, Some(PathBuf::from("./data/spool")));
        assert_eq!(local.destination_kind(), DestinationKind::Local);
        assert_eq!(local.version(), 3);
        assert_eq!(local.metrics_addr(), Some(DEFAULT_METRICS_ADDR));
        assert_eq!(local.flush_interval_ms, Some(250));
        assert_eq!(local.flush_max_events, Some(2000));
        let src = local.source.as_ref().unwrap();
        assert_eq!(src.port, 5432);
        assert_eq!(src.namespace, "public");
        assert_eq!(local.declared_tables()?, vec!["items", "orders"]);

        let rest = Config::parse_str(
            r#"
            [source]
            host = "pg.internal"
            port = 5433
            database = "shop"
            user = "postberg"
            slot = "shop_slot"
            publication = "shop_pub"
            namespace = "sales"
            tables = ["orders"]

            [destination]
            kind = "rest"
            iceberg_version = 3
            tables_url = "http://127.0.0.1:8181/v1/namespaces/sales/tables"
            location = "s3://warehouse/sales"
            endpoint = "http://127.0.0.1:9000"
            region = "us-east-1"
            checkpoint_location = "s3://warehouse/checkpoints/shop"

            [sync]
            data_dir = "./postberg-data"
            spool_dir = "./postberg-data/spool"
            metrics_addr = "0.0.0.0:9109"

            [advanced]
            writer_epoch = 4
            process_credit_bytes = 2147483648
            max_wire_frame_bytes = 33554432
            tx_spool_threshold_bytes = 4194304
            compaction_file_threshold = 16
            compaction_memory_bytes = 67108864
            spool_max_bytes = 2147483648
            spool_max_xids = 128
            spool_max_fds = 256
            spool_reserve_bytes = 134217728
            spool_reserve_inodes = 512
            allow_tmp_spool = true
            index_cache_bytes = 67108864
            index_write_buffer_bytes = 33554432
            heartbeat_interval_ms = 1500
            heartbeat_write_timeout_ms = 1000
            wal_elevated_tte_secs = 600
            wal_critical_tte_secs = 180
            db_free_storage_bytes = 10737418240
            max_no_progress_replays = 5
            "#,
        )?;
        assert_eq!(rest.destination_kind(), DestinationKind::Rest);
        assert_eq!(rest.directory, PathBuf::from("./postberg-data"));
        assert_eq!(rest.metrics_addr(), Some("0.0.0.0:9109"));
        assert_eq!(rest.writer_epoch, Some(4));
        assert_eq!(rest.process_credit_bytes, Some(2 << 30));
        assert_eq!(rest.spool_threshold(), 4 << 20);
        assert_eq!(rest.spool_limits().max_fds, 256);
        assert_eq!(rest.spool_limits().max_bytes, 2 << 30);
        assert_eq!(rest.spool_limits().reserve_bytes, 128 << 20);
        assert_eq!(rest.index_budget(1)?.total_bytes(), 96 << 20);
        assert_eq!(rest.wire_limit(), 33_554_432);
        assert_eq!(rest.spool_limits().max_xids, 128);
        assert!(rest.allow_tmp_spool());
        assert!(rest.index_budget(2)?.total_bytes() > 0);
        let r = rest.remote.as_ref().unwrap();
        assert_eq!(r.region, "us-east-1");
        assert_eq!(r.location, "s3://warehouse/sales");

        let s3t = Config::parse_str(
            r#"
            [source]
            host = "rds.example.com"
            database = "app"
            user = "postberg"
            slot = "s3t_slot"
            publication = "s3t_pub"
            tables = ["events"]

            [destination]
            kind = "s3_tables"
            table_bucket_arn = "arn:aws:s3tables:eu-west-1:123456789012:bucket/lake"
            namespace = "analytics"
            checkpoint_location = "s3://cp-bucket/postberg"
            trust_external_replacements = true
            managed_compaction = true

            [destination.retention]
            retention_owner = "postberg"
            exclusion = "inception_exclusion"
            list_delete_granted = true

            [sync]
            directory = "./state"
            metrics_addr = "off"
            "#,
        )?;
        assert_eq!(s3t.destination_kind(), DestinationKind::S3Tables);
        assert_eq!(s3t.version(), 2);
        assert_eq!(s3t.metrics_addr(), None);
        assert_eq!(s3t.trust_external_replacements, Some(true));
        assert!(s3t.retention.is_some());
        assert_eq!(
            s3t.s3_tables.as_ref().unwrap().checkpoint_region()?,
            "eu-west-1"
        );
        Ok(())
    }

    #[test]
    fn metrics_addr_defaults_disable_and_validation() -> TestResult<()> {
        assert_eq!(parse_metrics_addr(None)?, Some(DEFAULT_METRICS_ADDR.into()));
        assert_eq!(parse_metrics_addr(Some(""))?, None);
        assert_eq!(parse_metrics_addr(Some("   "))?, None);
        assert_eq!(parse_metrics_addr(Some("off"))?, None);
        assert_eq!(parse_metrics_addr(Some("OFF"))?, None);
        assert_eq!(
            parse_metrics_addr(Some("127.0.0.1:0"))?,
            Some("127.0.0.1:0".into())
        );
        assert_eq!(
            parse_metrics_addr(Some("[::1]:9108"))?,
            Some("[::1]:9108".into())
        );
        assert_eq!(
            parse_metrics_addr(Some("localhost:9108"))?,
            Some("localhost:9108".into())
        );

        for invalid in [
            "not-an-addr",
            ":9108",
            "127.0.0.1:",
            "127.0.0.1:99999",
            "http://127.0.0.1:9108",
            "::1:9108",
            "127.0.0.1: 9108",
        ] {
            assert!(
                parse_metrics_addr(Some(invalid)).is_err(),
                "expected invalid metrics_addr `{invalid}` to fail"
            );
        }
        Ok(())
    }

    #[test]
    fn rejects_conflicting_and_invalid_fields() {
        let cases = [
            // Legacy [remote] + new [destination]
            r#"
            directory = "./d"
            [remote]
            tables_url = "http://x"
            location = "s3://b/t"
            endpoint = "http://s3"
            region = "us-east-1"
            [destination]
            kind = "local"
            "#,
            // Legacy [s3_tables] + new [destination]
            r#"
            directory = "./d"
            [s3_tables]
            table_bucket_arn = "arn:aws:s3tables:us-east-1:123456789012:bucket/b"
            namespace = "ns"
            [destination]
            kind = "local"
            "#,
            // Legacy top-level directory + sync.directory
            r#"
            directory = "./d1"
            [sync]
            directory = "./d2"
            "#,
            // sync.directory + destination.directory
            r#"
            [destination]
            kind = "local"
            directory = "./d1"
            [sync]
            directory = "./d2"
            "#,
            // destination.directory forbidden for rest
            r#"
            [destination]
            kind = "rest"
            directory = "./d1"
            tables_url = "http://x"
            location = "s3://b/t"
            endpoint = "http://s3"
            region = "us-east-1"
            "#,
            // Legacy spool_dir + sync.spool_dir
            r#"
            directory = "./d"
            spool_dir = "./s1"
            [sync]
            spool_dir = "./s2"
            "#,
            // Legacy flush_interval_ms + sync.flush_interval_ms
            r#"
            directory = "./d"
            flush_interval_ms = 100
            [sync]
            flush_interval_ms = 200
            "#,
            // Legacy iceberg_version + destination.iceberg_version (local)
            r#"
            directory = "./d"
            iceberg_version = 3
            [destination]
            kind = "local"
            iceberg_version = 2
            "#,
            // Legacy iceberg_version + destination.iceberg_version (s3-tables)
            r#"
            directory = "./d"
            iceberg_version = 3
            [destination]
            kind = "s3-tables"
            table_bucket_arn = "arn:aws:s3tables:us-east-1:123456789012:bucket/b"
            namespace = "ns"
            iceberg_version = 2
            "#,
            // Legacy checkpoint_location + destination.checkpoint_location
            r#"
            directory = "./d"
            checkpoint_location = "s3://a/cp"
            [destination]
            kind = "local"
            checkpoint_location = "s3://b/cp"
            "#,
            // Legacy [retention] + [destination.retention]
            r#"
            directory = "./d"
            [retention]
            retention_owner = "postberg"
            exclusion = "inception_exclusion"
            [destination]
            kind = "local"
            [destination.retention]
            retention_owner = "postberg"
            exclusion = "inception_exclusion"
            "#,
            // Legacy writer_epoch + advanced.writer_epoch
            r#"
            directory = "./d"
            writer_epoch = 1
            [advanced]
            writer_epoch = 2
            "#,
            // Legacy fjall_cache_bytes + advanced.index_cache_bytes
            r#"
            directory = "./d"
            fjall_cache_bytes = 1048576
            [advanced]
            index_cache_bytes = 2097152
            "#,
            // destination.kind = local with rest field
            r#"
            [sync]
            directory = "./d"
            [destination]
            kind = "local"
            tables_url = "http://x"
            "#,
            // destination.kind = rest missing endpoint
            r#"
            [sync]
            directory = "./d"
            [destination]
            kind = "rest"
            tables_url = "http://x"
            location = "s3://b/t"
            region = "us-east-1"
            "#,
            // destination.kind = s3-tables with rest location
            r#"
            [sync]
            directory = "./d"
            [destination]
            kind = "s3-tables"
            table_bucket_arn = "arn:aws:s3tables:us-east-1:123456789012:bucket/b"
            namespace = "ns"
            location = "s3://b/t"
            "#,
            // Missing directory completely
            r#"
            [destination]
            kind = "local"
            "#,
            // Both source.table and source.tables
            r#"
            directory = "./d"
            [source]
            host = "127.0.0.1"
            database = "postgres"
            user = "postgres"
            slot = "s"
            publication = "p"
            table = "items"
            tables = ["items"]
            "#,
            // Ambiguous destination.table with source.tables
            r#"
            [sync]
            directory = "./d"
            [source]
            host = "127.0.0.1"
            database = "postgres"
            user = "postgres"
            slot = "s"
            publication = "p"
            tables = ["items", "orders"]
            [destination]
            kind = "rest"
            tables_url = "http://x"
            table = "items"
            location = "s3://b/t"
            endpoint = "http://s3"
            region = "us-east-1"
            "#,
            // Invalid iceberg_version
            r#"
            directory = "./d"
            iceberg_version = 4
            "#,
            // Unknown field in [sync]
            r#"
            directory = "./d"
            [sync]
            unknown_knob = true
            "#,
        ];

        for (idx, toml_str) in cases.iter().enumerate() {
            assert!(
                Config::parse_str(toml_str).is_err(),
                "case {idx} should have failed validation:\n{toml_str}"
            );
        }
    }

    #[test]
    fn from_file_reads_valid_config_and_preserves_io_error_on_missing() -> TestResult<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("postberg.toml");
        fs::write(
            &path,
            "[destination]\nkind = \"local\"\ndirectory = \"./data\"\n",
        )?;
        let cfg = Config::from_file(&path)?;
        assert_eq!(cfg.directory, PathBuf::from("./data"));
        assert_eq!(cfg.metrics_addr(), Some(DEFAULT_METRICS_ADDR));

        let missing = dir.path().join("does-not-exist.toml");
        let Err(err) = Config::from_file(&missing) else {
            panic!("expected missing config error");
        };
        assert!(
            crate::error::find_error::<std::io::Error>(&err).is_some(),
            "expected std::io::Error frame in {err:?}"
        );
        Ok(())
    }
}
